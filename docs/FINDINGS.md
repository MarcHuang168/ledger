# Findings

A running record of what was measured while building the ledger, including
the guesses that turned out to be wrong. Newest entries at the bottom.

**Environment for all numbers below:** Apple M5 Max (18 cores, 64 GB), macOS;
PostgreSQL 16 in Docker (colima VM with 8 CPUs, 8 GB), `fsync` and
`synchronous_commit` on; server and load generator on the same machine;
64 concurrent clients. Each run writes its full configuration to
`results/chaos-<run>.json`.

**Method:** unless marked "single run", every figure is the median of 3 runs,
each on a freshly created database. Three identical runs differed by about 1%
(2945 / 2962 / 2978 transfers/s), with one outlier of 9% seen later, which is
why single runs are not trusted.

All figures in sections 1-4 use the `uniform` profile (random two-party
transfers, no history in the database). They were taken to locate
bottlenecks. They are not the headline numbers.

## 1. A hot account halves throughput (single runs)

200,000 transfers, no faults, 100 accounts, 32 database connections.

| Share of transfers between the same two accounts | Transfers/s | p50 | p99 |
|---|---|---|---|
| 20% | 1695 | 21.8 ms | 208.3 ms |
| 0%  | 3310 | 16.7 ms | 54.5 ms |

Transfers on the same account queue on its row lock, one at a time. This is
the "hot accounts" limitation in DESIGN.md, measured.

## 2. Switching from database/sql to native pgx did not make it faster

Expected: faster. Measured: 3310 transfers/s before (single run) and 2962
after (median of 3), same settings as the 0% row above. The "before" figure
is a single run, so the size of the drop is uncertain, but there was no gain.
A transfer is about a dozen round trips to the database, and the port did not
remove any (it added one, to release the savepoint).

## 3. With few accounts the limit is row locks, not connections

200,000 transfers, no faults, no hot pair. Transfers/s:

| | 100 accounts | 2000 accounts |
|---|---|---|
| 32 connections | 2962 | 3511 |
| 64 connections | 3094 | 4626 |

- Guess: "32 connections for 64 clients is the cap." Wrong for 100 accounts:
  doubling the pool gave +4.5% and p99 went from 38.6 ms to 93.4 ms. The
  queue only moved from the pool into the database.
- With 100 accounts, 64 clients each locking 2 of them collide most of the
  time. With 2000 accounts the collisions mostly disappear: +19% at 32
  connections, and p99 drops from 38.6 ms to 22.9 ms.
- Once contention is gone, more connections do help (+32%), but not
  linearly: time per transfer inside the database grows from about 9 ms to
  about 14 ms. What saturates next has not been measured.

## 4. Bug: the test suite failed when run on many cores

`TestConcurrentDuplicateRequestsChargeOnce` failed once: 3 of 30 concurrent
duplicates got HTTP 500. No money moved twice.

- Cause: `go test ./...` runs packages in parallel. Each test opened a pool of
  up to 64 connections; five packages at once exceeded PostgreSQL's default
  `max_connections = 100`. The database log showed exactly three
  `FATAL: sorry, too many clients already` at the second the test failed.
  It never happened on a 2-core machine, where fewer packages run at once.
- Why it took a database log to find: the test discarded the server's log.
- Fixes: test pools are capped at 12 connections; the API tests print the
  server log; and the server now answers `503 database_unavailable` (retry)
  instead of `500` when PostgreSQL refuses or drops a connection.

## 5. Realistic workload: one fee account serialises every payment

`marketplace` profile on a loaded dataset: 100,000 customers, 1,000
merchants, 1,000,000 past payments (2.1 million transactions, 5.2 million
entries; loading took 136-149 s). 60,000 write operations per run plus two
reads after each write, no faults, 32 database connections. Runs reuse the
dataset, so each starts with about 3% more rows than the one before; three
runs still agreed within 3%.

| Fee accounts | Writes/s | Reads/s | Write p50 | Write p99 | Read p50 | Connections waiting for a row lock (of 32) |
|---|---|---|---|---|---|---|
| 1  | 536  | 1073 | 25.7 ms | 394.6 ms | 20.0 ms | 29.3 (one run) |
| 16 | 1775 | 3549 | 16.2 ms | 71.7 ms  | 6.6 ms  | 13.6 |

- With the natural model (the platform has one fee account) throughput is a
  sixth of the uniform profile's. The harness samples `pg_stat_activity` four
  times a second: on average 29.3 of the server's 32 connections were waiting
  for a row lock and 0.5 were executing. The database was idle; requests were
  queued behind one row.
- Which row? Controlled experiment: spread the fee over 16 accounts, change
  nothing else. Writes/s went up 3.3x and p99 fell from 394.6 ms to 71.7 ms.
  So it was the fee account, which takes part in every payment.
- Reads got 3x faster too although reads take no row locks: they had been
  waiting for a free connection, and the connections were held by writers
  stuck in the lock queue.
- 13.6 connections still wait for row locks with 16 fee accounts. The likely
  cause is the most popular merchants (Zipfian 0.99); not verified.

Splitting the fee account is a change in how the platform uses the ledger,
not in the ledger. The ledger itself still serialises all writes to one
account.

## 6. Batching the write statements: a small gain, less than expected

After the account rows are locked, a transfer used to send three write
statements one at a time (transaction row, entries, balances). They are now
sent as one pgx batch: one network round trip instead of three, while the
locks are held. Same conditions as section 5.

| Fee accounts | Writes/s before | Writes/s after | Write p50 | Write p99 | Waiting for a row lock |
|---|---|---|---|---|---|
| 1  | 536  | 568 (+6%)   | 25.7 -> 45.5 ms | 394.6 -> 317.6 ms | 29.3 -> 28.7 |
| 16 | 1775 | 1982 (+12%) | 16.2 -> 14.7 ms | 71.7 -> 58.8 ms   | 13.6 -> 11.2 |

- Expected: cutting two of roughly six round trips under the lock would let a
  hot row turn over up to 1.5x faster. Measured: 1.06x. So network round
  trips are not what keeps a hot row locked.
- With one fee account the row still handles about 470 payments/s, roughly
  2.1 ms each.
- Guess: the 2.1 ms is the WAL flush at commit, which transactions queued on
  one row cannot share. Wrong: a diagnostic run with `synchronous_commit=off`
  for the server's sessions gave 573 writes/s against 568 (single run, not a
  result to quote; with it off a crash can lose recent commits).
- Ruled out so far: network round trips (mostly) and the disk flush. Not yet
  measured: the commit-time balance triggers, and the cost of handing a row
  lock from one waiting transaction to the next.
- The change is kept: it is one function, it helps a little everywhere, and
  nothing got worse except the median with a single fee account, where the
  queue is the whole story anyway.

## 7. Bug: the harness changed the meaning of the database URL

A diagnostic run passed `options=-c%20synchronous_commit%3Doff` in the
database URL. The server under test never became healthy. Its log said
`unrecognized configuration parameter "+synchronous_commit"`.

- Cause: the harness adds `application_name` to the URL before giving it to
  the server, and re-encoded the whole query string on the way. Go writes a
  space as `+`; pgx reads `+` literally. The harness's own connection used the
  original URL and worked, which made it look like a server problem.
- Fix: spaces are written as `%20`. A test now checks that every parameter
  survives the rewrite.

## 8. The smoke run was too short to kill anything

`make chaos-smoke` (5,000 transfers, `uniform` profile, empty scratch
database) was first wired up with the harness's default fault intervals: a
`SIGKILL` on average every 5 s, a database disconnect every 7 s. Three runs
per row; each cell lists the three values in ascending order.

| Fault intervals | Run time | Server kills | DB connections terminated | Dropped requests + responses | Result |
|---|---|---|---|---|---|
| defaults (5 s / 7 s) | 3.2 / 3.3 / 3.4 s | 0 / 0 / 0 | 0 / 0 / 0 | 155 / 159 / 189 | pass |
| 1 s / 1 s | 3.7 / 3.9 / 4.1 s | 2 / 3 / 4 | 36 / 43 / 57 | 167 / 179 / 196 | pass |

- With the defaults all three runs passed without a single crash or
  disconnect. The first kill comes 2.5 to 7.5 s after the start and the first
  disconnect after 3.5 to 10.5 s; the run was over by then. A green smoke run
  said nothing about crash recovery.
- The README had said the smoke run takes "~10 s". That was never measured on
  this machine; it takes 4 to 5 s including the build check and creating the
  database.
- Fix: the `chaos-smoke` target passes `-kill-every 1s -db-kill-every 1s`.
  The harness defaults are unchanged; they suit runs of a minute or more.
- Second fix, so that this cannot happen silently again: the harness now
  ends with the verdict `INVALID` (exit status 3) when server kills or
  database disconnects are switched on and not one happened. Checked: 5,000
  transfers with the default intervals now end `INVALID`; `make chaos-smoke`
  ends `PASS` with 2 kills and 35 terminated connections.
- Not yet verified: how long the smoke run takes on a GitHub Actions runner,
  which has fewer cores.

## Open

- Whether the remaining lock waits in the marketplace profile are the popular
  merchants, and how to shorten the time a hot row stays locked.
- Final figures with faults injected, on a freshly loaded dataset per run.
- What limits the database beyond 64 connections.
