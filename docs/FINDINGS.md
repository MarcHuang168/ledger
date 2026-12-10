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

**Added after section 9:** the median of 3 is not enough when two variants
are compared. Identical binaries measured forty minutes apart differed by 8%.
In sections 2, 3 and 6 the "before" and "after" runs were taken one block
after the other, not in turns, so a difference of less than about 10% in
those sections may be drift and is marked as unreliable there. From section 9
on, variants are run in turns in one session.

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

> Unreliable (see Method): the two figures were not measured in turns and
> differ by 11%, about the size of the drift seen in section 9. "No gain" is
> all that can be said; whether pgx was slower is not known.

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

> Partly unreliable (see Method): the four cells were not measured in turns.
> The +19% and +32% are larger than the drift and can be trusted in
> direction. The +4.5% from doubling the pool at 100 accounts is inside the
> drift: "doubling the pool did not help much" stands, the exact figure does
> not.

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

> Unreliable (see Method), and corrected in section 10. The before and after
> columns were not measured in turns, and +6% and +12% are inside the drift.
> Measured in turns the gain is larger: about +25% with one fee account and
> +21% with sixteen. So "1.06x" and the conclusion drawn from it, that network
> round trips are not what keeps a hot row locked, are wrong: round trips
> account for a good part of it. The `synchronous_commit` diagnostic compared
> two single runs 1% apart, which cannot rule the disk flush in or out; it
> only shows the flush is not most of the 2.1 ms.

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

## 9. Fault injection moved to Toxiproxy

The harness's own HTTP proxy is gone. Toxiproxy v2.13.0, compiled into the
harness, now sits between the load generator and the server and between the
server and PostgreSQL (TESTING.md, section 7). Lost requests and lost
responses are kept; two faults are new: the database link is slowed down
(150 ms +/- 75 ms per answer, 3 s at a time) and cut (all connections closed,
new ones refused, 300 ms at a time).

**Runs with every fault on, default intervals.** `uniform` profile, 100,000
transfers, fresh scratch database per run. All three passed: balance drift 0,
duplicates 0, lost 0.

| Run | Time | Server kills | Connections terminated by PostgreSQL | Link cuts | Slow periods | Requests lost | Responses lost | Client retries | of which after a client timeout |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 86.6 s | 14 | 169 | 9 | 5 | 1242 | 2482 | 12699 | 59 |
| 2 | 88.9 s | 17 | 159 | 7 | 6 | 1242 | 2468 | 11530 | 360 |
| 3 | 86.4 s | 14 | 188 | 7 | 5 | 1212 | 2466 | 11088 | 68 |

One `marketplace` run (10,000 customers, 100 merchants, 100,000 past
payments, 20,000 writes, single run) also passed, with 6 kills, 4 cuts and 3
slow periods.

**What each new fault does on its own** (20,000 transfers, every other fault
off, single runs):

| Only this fault | Times | Client retries | of which after a client timeout | p99 |
|---|---|---|---|---|
| Slow database link, every 4 s | 3 | 194 | 194 | 927.2 ms |
| Database link cut, every 3 s | 3 | 1260 | 0 | 310.2 ms |

They exercise different paths. A slow link makes clients give up after their
2 s timeout and retry while the first attempt is still running in the server.
A cut makes the server answer 503 at once.

**The harness still catches a broken server.** With the `Idempotency-Key`
ignored in the HTTP handler, a 20,000-transfer run ended `FAIL`: 2,628
duplicate transactions, balance drift of 1,916,834 cents on 100 of 100
accounts, 1,175 duplicate requests answered differently. Reconciliation
reported the ledger as clean, as expected.

**Bug found: the server answered 500 when the network to PostgreSQL failed.**
The first run through Toxiproxy left 422 `request failed` errors in the server
log: 390 refused connections, 27 `unexpected EOF`, 5 `conn closed`. The check
added in section 4 only looked at errors that carry a SQLSTATE, which is what
PostgreSQL sends when it terminates a session. When the link itself breaks
there is no message from PostgreSQL and so no SQLSTATE. The old harness could
not produce that failure, which is why it went unnoticed. No money was
affected, because clients retry a 500 as well, but the API promises
`503 database_unavailable` for this. Fix: `store.ConnectionLost` recognises a
refused connection, a connection that ends mid-exchange and one the driver
has closed; the server log of every later run is empty.

**Bug found: the harness gave up when the server died during startup.** In
run 1 above PostgreSQL terminated the server's connection while it was
applying the schema, and the server exited. The harness used to wait 30 s for
it to become healthy and then abort the run. It now starts the server again,
as a process supervisor would.

**Wrong guess, and a lesson about method.** With `-no-faults` there is now no
proxy at all. Guess: both benchmark configurations get faster. Config A is the
default (100 accounts, 20% of transfers between two hot accounts, 32
connections); config B is 2,000 accounts, no hot pair, 64 connections.
200,000 transfers, median of 3, transfers/s:

| | Before (own proxy in the path) | After (direct) | |
|---|---|---|---|
| Config A | 1715 | 1786 | +4.1% |
| Config B | 5595 | 5358 | -4.2% |

B looked slower. The two columns were measured about 40 minutes apart, so the
four combinations of old and new harness and old and new server binary were
run again on config B, taking turns, three rounds:

| Harness | Server binary | Transfers/s (3 runs) | Median |
|---|---|---|---|
| old (own proxy) | old | 5105 / 5195 / 5127 | 5127 |
| new (direct) | old | 5287 / 5268 / 5268 | 5268 |
| old (own proxy) | new | 5380 / 4958 / 5166 | 5166 |
| new (direct) | new | 5302 / 5198 / 5326 | 5302 |

- The same old binaries that gave 5595 gave 5127 forty minutes later: 8%
  less with nothing changed. The "-4.2%" was that drift, not the code.
- Measured in turns, the direct path is 2.6% to 2.8% faster and the server
  binary makes no visible difference (under 1%).
- The +4.1% for config A was not measured in turns, so only its direction can
  be trusted.
- Lesson: three runs in a row agree within about 2%, but that says nothing
  about a comparison made at another time. Variants must be run in turns in
  one session. What drifted is not known (not measured: temperature, the
  state of the PostgreSQL container after many dropped databases).

**Other consequences.**

- `make chaos-smoke` now injects all six faults in every run and takes 8 to
  13 s (three runs: 5 to 9 kills, 5 to 10 cuts, 4 to 8 slow periods).
- The `INVALID` verdict of section 8 now covers every fault, and also the
  case that a request sent through a lossy proxy is answered anyway.
- Toxiproxy v2.13.0 needs Go 1.27, so `go.mod` now says `go 1.27.0`.
- Not covered: a link that goes silent without closing connections.

## 10. Batching the write statements, measured again in turns

Section 6 reported +6% and +12% from sending the three write statements as
one batch, from runs that were not taken in turns. To check, a control server
was built from the current code with only that change undone (the three
statements sent one at a time), and the two servers were run in turns in the
order U B B U B U U B (U = unbatched control, B = batched, the current code),
four runs each per condition, no faults, same harness binary.

| Condition | Unbatched, writes/s | Batched, writes/s | Gain (medians) | p99 | Waiting for a row lock |
|---|---|---|---|---|---|
| `marketplace`, 16 fee accounts (dataset `m16`), 60,000 writes | 1832 / 1783 / 1905 / 1831 | 2183 / 2127 / 2344 / 2237 | 1832 -> 2210, +21% | 70.0 -> 52.3 ms | 13.7 -> 11.3 |
| `uniform`, 2,000 accounts, no hot pair, 64 connections, 200,000 transfers | 4536 / 4454 / 4516 / 4477 | 5348 / 5184 / 5291 / 5483 | 4497 -> 5320, +18% | 22.0 -> 18.1 ms | 1.4 -> 1.2 |
| `marketplace`, 1 fee account (dataset `m1`), 60,000 writes, first six runs | 535 / 424 / 530 | 680 / 611 / 665 | 530 -> 665, +25% | 405.1 -> 285.7 ms | 29.4 -> 28.7 |

- Batching is a real gain in all three conditions; in the first two the
  slowest batched run is faster than the fastest unbatched one. The change
  stays.
- The gain is two to four times what section 6 reported. Those figures were
  taken on different occasions and understated it.
- With one fee account the hot row now turns over about 545 payments/s
  (665 writes/s, 82% of them payments), 1.8 ms each, against about 435
  unbatched. Expected in section 6: up to 1.5x. Measured: 1.25x. Network round
  trips under the lock do matter.
- As section 6 saw, with one fee account the median gets worse (25.7 ->
  37.4 ms) while p99 gets better: more requests are in the queue at any time,
  and the queue moves faster.
- **The last two `m1` runs are left out of the table.** Both were about half
  as fast as the others: 256 writes/s unbatched, then 277 batched (so batched
  was ahead in all four adjacent pairs: +27%, +44%, +25%, +8%). The fourth
  run (424) was also slow. PostgreSQL autovacuumed `idempotency_keys` during
  the fourth run and `accounts` during the seventh. Whether that is the cause
  was not tested. Guess, unverified: dead versions of the fee account's row,
  which is updated in every payment, pile up and make each access to it
  slower until vacuum removes them; if so, this is also a candidate for the
  time the hot row stays locked (section 6). **That guess was wrong for runs
  seven and eight:** a game had been started on the machine 42 seconds before
  run seven (section 12). The slow fourth run is still unexplained.
- The datasets `m1` and `m16` each grew by 8 runs of 60,000 writes during
  this test.

## 11. Tests start their own PostgreSQL (testcontainers-go)

`internal/testdb` no longer needs a server that is already running. Each
package's tests start one PostgreSQL 16 container (testcontainers-go v0.45.0)
on first use and remove it at the end; `LEDGER_TEST_DATABASE_URL` still
points them at an existing server instead.

| `go test -race -count=1 ./...`, 3 runs each, same session | Wall time |
|---|---|
| Existing server | 16 / 16 / 15 s |
| One container per package (five containers) | 16 / 17 / 18 s |

- Starting five containers costs one to two seconds in total, because the
  packages start them in parallel.
- Guess: testcontainers finds Docker the way the `docker` command does.
  Wrong: v0.45.0 looks at `DOCKER_HOST` and `/var/run/docker.sock`, not at
  the command line's current context, and this machine runs Docker through
  Colima, which is selected by context. `testdb` asks `docker context
  inspect` for the endpoint when neither of the other two is there. With
  that, the tests run here with no environment variables set.
- The testcontainers PostgreSQL module starts the server with `fsync=off`.
  That is acceptable for these tests, which never stop PostgreSQL, and it is
  one more reason the chaos harness, not the test suite, is where durability
  is exercised: `make chaos` uses the `ledger-db` container, with `fsync` on.
- Checked: with no Docker reachable the tests fail with a message instead of
  being skipped; a test binary killed with `SIGKILL` leaves no container
  behind (the reaper removed it within 10 s); a test that needs no database
  starts no container.
- Not yet verified: the same on a GitHub Actions runner.
- Seen on the way: the `internal/ledger` tests took 7 to 9 s in the morning
  and 14 to 17 s later, with the old and the new `testdb` alike. The slowdown
  began around the time of the two slow runs in section 10. Explained in
  section 12: a game was running on the machine.

## 12. Where the drift came from: other programs on the fast cores

The slowdowns of sections 10 and 11 were investigated the same day.

**The machine.** The Apple M5 Max has 6 "Super" cores and 12 slower
"Performance" cores, and no efficiency cores. Measured with one busy thread:

| One busy thread | Speed (perl loop, million iterations/s) |
|---|---|
| On the host, normal priority (runs on a Super core) | 124.2 |
| On the host, background priority (`taskpolicy -b`, runs on a Performance core) | 42.4 |
| Inside the Docker virtual machine, normal priority | 110.4 |

A thread that macOS treats as background work is 2.9 times slower. The
virtual machine has 8 virtual CPUs for 6 Super cores: with all 8 busy the
Super cores are at 100% and the rest spills onto Performance cores. During
the benchmark the Super cores are 98% busy. They are the scarce resource, so
any other program that uses them slows the measurement down.

**What happened.** All times are local, 7 December.

| Time | Event | Speed |
|---|---|---|
| 10:50:06 | A game client is started on the machine | |
| from 10:50:48 | Last two `m1` runs of section 10 | half: 256 and 277 writes/s |
| 11:02 | All processes of the virtual machine have scheduling priority 4 (background) | |
| 11:05 to 11:15 | `internal/ledger` tests | 14 to 17 s instead of 7 to 9 s |
| from 11:18 | Priority back at 31; game client still open, using 1.7 cores | config B: 5075 transfers/s |
| 11:20 to 11:23 | Game closed | |
| 11:22 | `internal/ledger` tests | 7.8 s |
| 11:29 to 11:30 | Config B, three runs, no game | 5226 / 5223 / 5184 |

Config B (section 9) with the same binaries gave 5302 and 5320 in the
morning, so the speed is back within 2%.

- **Ruled out: thermal throttling.** The system's thermal pressure level was
  0 (nominal) at every probe, with the game running and under 8 busy
  threads, and no thermal warning is on record. Only the present can be
  checked this way, not the morning.
- **Ruled out: the virtual machine going stale.** Speed had recovered before
  Colima was restarted. After the restart the first six runs were 5057 /
  4960 / 4996 / 5105 / 4994 / 4935, slower than before it, and only then
  5226 / 5223 / 5184.
- **The halving goes with the background priority, not with the game's CPU
  use.** With the game client open and the virtual machine at normal
  priority, config B ran at 5075, 4% below normal. The half-speed runs
  coincide with priority 4. Guess: macOS Game Mode, which lowers background
  processes while a game is full screen. It fits what the user reports, a
  full-screen match from 10:50 to 11:15, but Game Mode itself was not
  switched on and off to test it.
- **Not explained: the 8% drift of section 9**, which happened before the
  game was started. Other desktop programs used between 1.5 and 2.2 cores
  during the probes, and the nine runs without the game after the restart
  spread over 5.9% (4935 to 5226). The runs with more CPU going to other
  programs were the slower ones, but that is six data points.

**Consequence for measuring.** A comparison is only valid if the machine was
in the same state for both sides. From here on every measurement is bracketed
by a fixed short benchmark (config B: `uniform`, 2,000 accounts, no hot
pair, 64 connections, 200,000 transfers, no faults, on its own scratch
database). If the benchmark before and the one after differ by more than 5%,
the measurement between them is discarded and repeated. Because the
benchmark alone spread over 5.9% above, two discarded runs in a row widen
the limit to 8%, and the results state the spread that was seen.

## 13. Final figures: marketplace profile, 1,000,000 customers

Taken on 7 December with `scripts/measure.sh` (TESTING.md, "Taking the
figures in the README"). These were the numbers in the README until
10 December; section 16 replaced them.

**Corrected on 10 December, after the code review (section 15).** Two columns
of this section do not mean what the README said they meant:

- "Writes/s" is operations resolved per second: committed transfers plus the
  overdrafts the server correctly refused. Without faults there are no
  refusals and the two are the same. With faults 2% of the operations are
  refusals, so the committed rate of the second set is about 466 (98% of 475).
- "Write p50 / p99" is the latency of the one attempt that was answered. It
  leaves out the attempts that failed before it and the pauses between them.
  The README said "with faults the latency includes the client's retries".
  It did not. The harness of that day did not record the whole wait, so
  these runs cannot be corrected; section 16 has both latencies.

**Dataset.** 1,000,000 customers, 1,000 merchants, one fee account,
10,000,000 past payments: 1,001,002 accounts, 21,000,000 transactions,
52,000,000 entries, 13 GB. Loading took 1,565 s.

**One copy instead of one load per run.** The plan was to load the dataset
again for every run. The loader draws random numbers, so every load would
have produced different data, and at 26 minutes a load is longer than a run.
Instead the dataset was loaded once into a template database and every run
got a copy (`CREATE DATABASE ... TEMPLATE ... STRATEGY FILE_COPY`), which is
the same starting point byte for byte.

**Each run** is bracketed by the calibration benchmark of section 12 and is
discarded if the benchmark before and after differ by more than 5%.

### Bug: the template was not vacuumed, and the script did not notice

`measure.sh load` ends with `VACUUM (FREEZE, ANALYZE)` on the template. It
failed:

    ERROR:  could not resize shared memory segment "/PostgreSQL.2375541596"
    to 67128672 bytes: No space left on device

A parallel vacuum allocates its working memory (`maintenance_work_mem`,
64 MB) in shared memory, and a Docker container has 64 MB of `/dev/shm` by
default. That `psql` call was the only one in the script without
`ON_ERROR_STOP`, so the script carried on. It was found by reading the log
after the first set of runs was finished.

State of the template during the first set: only autovacuum had cleaned it,
during the load. 85% of the pages of `entries` and 92% of `transactions`
were marked all-visible, nothing was frozen, and `accounts` had 38,637 dead
rows on record. Nothing touched the template between the end of the load and
the last run of the set (no autovacuum, by `pg_stat_user_tables`), so the
runs of the first set did start from the same state. It was just not the
state the procedure describes.

Fix: `ON_ERROR_STOP` on that call and `VACUUM (FREEZE, ANALYZE, PARALLEL 0)`.
The same command was then run on the existing template (15 s; every page
all-visible afterwards) and all runs were repeated as a second set. The
dataset was not loaded again.

### First set: template not vacuumed (11:43 to 13:54)

A video app was running; other programs used about 1.5 cores until 13:30.

| Run | Calibration before / after | Difference | | Writes/s | Write p99 | Reads/s |
|---|---|---|---|---|---|---|
| no faults 1 | 5118 / 5082 | 0.7% | valid | 696 | 290 ms | 1,391 |
| no faults 2 | 5085 / 5123 | 0.7% | valid | 706 | 287 ms | 1,411 |
| no faults 3 | 5112 / 5242 | 2.5% | valid | 697 | 287 ms | 1,395 |
| faults 1 | 5127 / 5158 | 0.6% | valid | 436 | 459 ms | 837 |
| faults 2 | 5043 / 5147 | 2.1% | valid | 438 | 467 ms | 841 |
| faults 3, first attempt | 5061 / 5850 | 15.6% | discarded | 441 | 458 ms | 846 |
| faults 3, second attempt | 5756 / 5469 | 5.0% | valid | 474 | 408 ms | 911 |

Medians of the valid runs: 697 writes/s without faults, 438 with.

Between 13:30 and 13:40 the CPU used by other programs fell from about 1.5
cores to about 0.3, and the calibration rose from about 5,100 to about
5,800. That is what discarded the first attempt of "faults 3"; the attempt
itself (441) agrees with the two runs before it. The second attempt ran on
the faster machine and is 8% above them. The bracket rule compares before
and after one run. It does not catch a change between runs, so the three
valid fault runs of this set were not taken in the same machine state.

### Second set: template vacuumed (13:57 to 15:35). The README figures until 10 December.

Other programs used between 0.2 and 2.8 cores (5-minute averages), most of
it in bursts between 14:05 and 14:30.

| Run | Calibration before / after | Difference | Limit | | Writes/s | Write p50 / p99 | Reads/s | Read p50 / p99 |
|---|---|---|---|---|---|---|---|---|
| no faults 1, first attempt | 5688 / 5345 | 6.0% | 5% | discarded | 747 | 31.9 / 259 ms | 1,494 | 14.2 / 30.9 ms |
| no faults 1, second attempt | 5464 / 5335 | 2.4% | 5% | valid | 721 | 31.8 / 276 ms | 1,442 | 14.8 / 32.0 ms |
| no faults 2 | 5448 / 5554 | 1.9% | 5% | valid | 732 | 32.7 / 269 ms | 1,463 | 14.5 / 31.9 ms |
| no faults 3, first attempt | 5444 / 5812 | 6.8% | 5% | discarded | 749 | 32.3 / 261 ms | 1,498 | 14.2 / 30.9 ms |
| no faults 3, second attempt | 5510 / 5806 | 5.4% | 5% | discarded | 742 | 32.1 / 264 ms | 1,485 | 14.3 / 31.0 ms |
| no faults 3, third attempt | 5730 / 5701 | 0.5% | 8% | valid | 754 | 32.6 / 254 ms | 1,508 | 14.1 / 30.6 ms |
| faults 1 | 5609 / 5561 | 0.9% | 8% | valid | 475 | 24.7 / 399 ms | 912 | 17.8 / 41.7 ms |
| faults 2 | 5737 / 5884 | 2.6% | 8% | valid | 477 | 24.7 / 384 ms | 915 | 17.7 / 40.8 ms |
| faults 3 | 5772 / 5726 | 0.8% | 8% | valid | 467 | 24.9 / 419 ms | 896 | 17.9 / 41.6 ms |

Medians of the valid runs: 732 writes/s without faults (721 to 754), 475
with (467 to 477).

- **The limit.** "No faults 3" was discarded twice in a row at 5%, so the
  limit became 8% for the last four runs, as the rule says. None of them
  needed it: every accepted run of both sets was within 5.0%.
- **Spread of the calibration.** 5,335 to 5,884 in this set (10%); 5,043 to
  5,850 in the first set (16%), and 5,043 to 5,242 (4%) while the video app
  ran steadily. Differences below about 10% between these figures and a
  rerun on this machine mean nothing.
- **The discarded runs are not outliers.** The three discarded no-fault runs
  gave 742 to 749, inside the range of the valid ones. The rule rejects a
  run because the machine changed during it, not because the result looks
  wrong.

**Faults in the second set**, per run:

| | faults 1 | faults 2 | faults 3 |
|---|---|---|---|
| Committed / refused for insufficient funds | 490,029 / 9,971 | 490,026 / 9,974 | 490,023 / 9,977 |
| Server kills | 192 | 195 | 198 |
| DB connections terminated | 2,233 | 2,075 | 2,161 |
| DB link cuts / slow periods | 87 / 65 | 96 / 65 | 89 / 71 |
| Requests / responses dropped | 16,833 / 33,534 | 16,658 / 33,679 | 16,575 / 33,244 |
| Client retries (after the client's own timeout) | 117,426 (1,518) | 118,631 (1,508) | 117,289 (1,513) |
| Duplicate groups / key reuse probes | 25,140 / 4,965 | 25,129 / 4,979 | 25,127 / 4,970 |
| Reads succeeded / failed | 959,682 / 40,318 | 959,732 / 40,268 | 959,893 / 40,107 |
| Balance drift, duplicates, lost, violations | 0 | 0 | 0 |

All 16 runs of both sets, discarded ones included, passed verification:
reconciliation clean, no drift, no transfer committed twice, none lost. The
first set's fault runs injected 52,397 to 53,103 faults each.

Reads are not retried by the harness, so the 4% that failed are the reads
that met a dead server or a lost response.

**What the figures say.**

- Faults cost about a third of the throughput (475 against 732) and raise
  the p99 of the answering attempt from 269 ms to 399 ms. The p50 of the
  answering attempt is lower with faults (25 ms against 33 ms), and the
  average number of connections waiting for a row lock falls from 28.7 to
  about 24 of 32. **Wrong as first written:** this bullet compared 25 ms
  with 33 ms as if both were what the caller waits. With faults the 25 ms
  leaves the retries out, so the comparison said less than it seemed to.
  Section 16 measured the whole wait: the p50 is still lower with faults
  (26 ms against 33 ms), but the p95 and p99 are far higher (267 and 833 ms
  against 164 and 264 ms). The guess about the cause is in section 16.
- The single fee account is still the limit, as in section 5: 28.7 of 32
  connections wait for a row lock when there are no faults.
- Section 5 measured 100,000 customers and 1,000,000 past payments. These
  runs have ten times the data. The two were taken days apart and are not
  compared here.

**Did the missing vacuum matter?** Not measured properly: the two sets were
taken one after the other, not in turns, and the machine was faster during
the second. The first set is 5% (no faults) and 8% (faults) below the
second, and its calibration was 7% to 12% lower. The one fault run of the
first set that ran on the faster machine gave 474, the same as the second
set's 467 to 477. Guess: the vacuum made no visible difference and the gap
between the sets is the machine. It would take runs in turns from two
templates to know.

## 14. Dockerfile and docker-compose.yml, run for the first time

Both had been written without Docker at hand. Run on 7 December (Docker
29.5.2 in Colima, Docker Compose 5.8.0), under a separate project name and
with `LEDGER_DB_PORT=5433` so as not to collide with the development
database. Neither file needed a change.

| Check | Result |
|---|---|
| `docker build .` | Builds in 55 s including the base image downloads; `golang:1` is Go 1.27.4, new enough for `go.mod` |
| Image | 29.4 MB, runs as user 65532 (non-root) |
| `docker compose up --build -d --wait` | PostgreSQL becomes healthy, then the server starts and applies the schema; `/healthz` answers 200 |
| Create two accounts, transfer 1000, send the transfer again | 201, then 201 with `Idempotent-Replayed: true` and the same transaction; balance 1000 |
| Same key, different amount | 422 |
| `/admin/reconciliation`, and `bin/recon` from the host against port 5433 | `ok: true`, exit status 0 |
| `docker stop` on the server | Logs "shutting down", exits with status 0 in 0.1 s |
| `docker compose up -d --wait db` | Starts PostgreSQL alone |

What was wrong was the comment at the top of `docker-compose.yml`: it said
the `db` service was for the tests and the chaos harness. The tests start
their own PostgreSQL (section 11), and the Makefile's chaos targets address
the container `ledger-db` by name, which Compose does not create. The comment
now says what the file is for, and the README mentions it.

CI builds the image on every push (added on 11 December); it does not
start it or publish it.

## 15. Code review: what it found, and what reproduced

A review of the whole repository on 10 December found no accounting error.
It found three things the harness reported wrongly or not at all, two server
bugs, three small defects and three sentences in the documents that claimed
too much. Each server bug was reproduced by a test before it was fixed.

### The harness

**The latency with faults left the retries out.** `send()` timed each
attempt and reported the one that was answered. An operation that timed out
after 2 s, paused, and was answered in 25 ms on the second attempt counted
as 25 ms. The README said the opposite ("with faults the latency includes
the client's retries"). The harness now records both: end to end, from the
first attempt to the definite answer, and the answering attempt alone. In
the smoke run (5,000 operations, all faults) the two are 24.7 and 23.8 ms at
p50 but 1,549.5 and 297.9 ms at p99. Section 13 is corrected; section 16 has
the new figures.

**"Writes/s" counted refusals.** The rate was (committed + refused for
insufficient funds) / elapsed. The report now has both
`operations_per_second` and `committed_per_second`, and the README uses the
committed one.

**A 500 was retried and never counted.** A server bug that answered 500 and
then succeeded on the retry would have passed. 500s are now counted, on
writes and on reads, and one is enough to fail the run. The server logs of
both sets of section 13 have no "request failed" line, so none happened
there. The JSON keys for latency changed with this (`latency_p50_ms` and
its siblings became `end_to_end_latency_ms` and
`answering_attempt_latency_ms`), so reports from before and after 10
December do not have the same shape.

### Bug: text PostgreSQL cannot store was answered with 500

A NUL byte (`"\u0000"` in JSON, `%00` in a URL) or invalid UTF-8 (`%ff`) in
an account name, a description, an id in the body or the path, or the
`Idempotency-Key` header reached PostgreSQL, which refused it with SQLSTATE
22021, and `fail()` turned that into 500 `internal_error`. `TestTextPostgresCannotStoreIsRefused` has 15 such
requests; all 15 got 500 before the fix and get 400 `invalid_request` after
it, and the balance the test watches does not move. The fix maps SQLSTATE
22021 in `fail()`. It does not validate each field by hand: the database is
the one that knows what it can store, and a field added later is covered
without anyone remembering to.

### Bug: reconciliation over HTTP timed out on a large database

`GET /admin/reconciliation` ran under `REQUEST_TIMEOUT` (10 s). On a copy of
the 52-million-entry template:

| | Answer | After |
|---|---|---|
| Before the fix | 503 `timeout` | 10.00 s |
| After the fix, three requests | 200, `ok: true` | 31.5 / 31.2 / 31.3 s |
| `bin/recon` on the same copy | exit status 0 | 31.2 s |

The route now has its own limit, `RECON_TIMEOUT` (default 5 minutes), and
the README and DESIGN.md recommend `cmd/recon` for large databases. The
review quoted about 39 s; that is reconciliation plus the harness's own
verification. `TestReconciliationHasItsOwnTimeout` sets the request timeout
to 1 ns and checks that an ordinary request gets 503 and reconciliation 200.

### Three small defects

| Defect | Reproduced | Fix |
|---|---|---|
| `store.InTx` paused once more after its last failed attempt, so a caller waited for nothing, and a context cancelled during that pause replaced the real error | `TestInTxDoesNotPauseAfterTheLastAttempt` got `context canceled` in place of the deadlock error | Return straight after the last attempt |
| `runTx` had no deferred rollback, so a panic in the callback kept the connection | `TestInTxReturnsTheConnectionWhenFnPanics` hung on the old code until its 30 s timeout: closing the pool waits for the leaked connection | `defer tx.Rollback` |
| `http.Server` had no `ReadTimeout`, so a client could hold a connection open by sending a body slowly | A stalled body against the new binary was answered 400 after 10.0 s | `ReadTimeout` 10 s |

`ReadTimeout` bounds reading the request and nothing else. Tried on a
scratch server: a handler that runs longer than `ReadTimeout` is not cut
off, so the 31 s reconciliation is not affected by it.

### Three claims that were too wide

Checked in a throwaway database before the documents were changed.

- **"The database's checks hold even for a client that bypasses the
  service."** Only for a role that cannot switch them off. As superuser,
  `ALTER TABLE entries DISABLE TRIGGER` followed by deleting an entry
  worked, and so did committing a one-sided transaction under
  `session_replication_role = replica`. A role with only SELECT, INSERT,
  UPDATE and DELETE got "must be owner of table entries" and "permission
  denied to set parameter", and both triggers still fired. The service
  connects as `postgres`, a superuser, in every setup in this repository.
- **Nothing but the Go code checks what a reversal contains.** A
  "reversal" inserted directly with other accounts and amounts than the
  transaction it names committed, and reconciliation does not look.
- **Idempotency keys are not deleted when they expire.** `Execute` does not
  look at the expiry; a key is replayed until the purge job deletes it. The
  job runs once an hour and for the first time after an hour of uptime, so
  a key lives for its TTL plus up to an hour, and a server restarted more
  often than hourly never purges. DESIGN.md said keys were deleted on
  expiry.

## 16. Final figures again, with the reviewed code

Taken on 10 December, 20:03 to 21:41, with the code of commit `42a1b6a`
(after the changes of section 15) and the same procedure and template
database as the second set of section 13. These are the numbers in the
README. The reports are in `docs/results/2026-12-10`.

| Run | Calibration before / after | Difference | | Committed/s | Operations/s | Write, end to end, p50 / p95 / p99 | Write, answering attempt, p50 / p99 | Reads/s | Read p50 / p99 |
|---|---|---|---|---|---|---|---|---|---|
| no faults 1 | 5858 / 5980 | 2.1% | valid | 739 | 739 | 32.9 / 164 / 264 ms | 32.9 / 264 ms | 1,477 | 14.4 / 31.2 ms |
| no faults 2 | 5882 / 5819 | 1.1% | valid | 739 | 739 | 33.1 / 163 / 260 ms | 33.1 / 260 ms | 1,477 | 14.4 / 31.1 ms |
| no faults 3 | 5594 / 5797 | 3.6% | valid | 729 | 729 | 32.8 / 167 / 268 ms | 32.8 / 268 ms | 1,459 | 14.6 / 31.6 ms |
| faults 1 | 5858 / 5665 | 3.3% | valid | 462 | 471 | 26.7 / 277 / 861 ms | 25.3 / 393 ms | 904 | 18.1 / 42.0 ms |
| faults 2, first attempt | 5637 / 6070 | 7.7% | discarded | 467 | 477 | 26.3 / 275 / 796 ms | 24.9 / 393 ms | 915 | 17.8 / 41.5 ms |
| faults 2, second attempt | 6091 / 6109 | 0.3% | valid | 466 | 475 | 26.1 / 267 / 833 ms | 24.7 / 384 ms | 913 | 17.6 / 41.0 ms |
| faults 3 | 6083 / 6078 | 0.1% | valid | 470 | 479 | 26.1 / 267 / 779 ms | 24.7 / 381 ms | 920 | 17.6 / 40.9 ms |

Medians of the valid runs: 739 committed writes/s without faults (729 to
739), 466 with (462 to 470). The limit stayed at 5% throughout. The longest
single wait was 0.76 to 0.85 s without faults and 4.6 to 5.1 s with.

**Faults**, per valid run:

| | faults 1 | faults 2 | faults 3 |
|---|---|---|---|
| Committed / refused for insufficient funds | 490,033 / 9,967 | 490,028 / 9,972 | 490,033 / 9,967 |
| HTTP attempts for the 500,000 operations | 674,073 | 673,243 | 672,970 |
| Faults injected | 52,814 | 52,619 | 52,679 |
| Server kills | 202 | 193 | 195 |
| DB connections terminated | 2,084 | 2,174 | 2,212 |
| DB link cuts / slow periods | 96 / 64 | 94 / 68 | 97 / 65 |
| Requests / responses dropped | 16,797 / 33,571 | 16,777 / 33,313 | 16,643 / 33,467 |
| Client retries (after the client's own timeout) | 118,813 (1,274) | 117,993 (1,300) | 117,727 (1,411) |
| Duplicate groups / key reuse probes | 25,147 / 4,966 | 25,142 / 4,966 | 25,140 / 4,963 |
| Reads succeeded / failed | 959,385 / 40,615 | 960,047 / 39,953 | 959,903 / 40,097 |
| Server answered 500 | 0 | 0 | 0 |
| Balance drift, duplicates, lost, violations | 0 | 0 | 0 |

All seven runs, the discarded one included, passed verification.

**The machine was not as idle as planned.** Nobody was using it, but the
sampler (CPU of every process except the harness, the server and the
virtual machine, every 30 s) shows other programs taking 2 to 4 cores from
20:03 to 20:23 and again from 20:28 to 20:46, and about 0.3 cores for the
remaining 55 minutes. The sampler records the total and not which program,
so what it was is not known (section 17 has a guess). The calibration follows it: 5,594 to 5,980
while the load was there, 6,070 to 6,109 after. So the three runs without
faults and "faults 1" were taken on the slower machine and "faults 2" and
"faults 3" on the faster one. The first attempt of "faults 2" straddles the
change and is the one the bracket rule discarded.

**Compared with the second set of section 13** (old harness, three days
earlier, so this is not a comparison in turns): 739 against 732 without
faults; 475 against 475 operations/s with faults; answering-attempt p99 384
against 399 ms. All inside the 10% that means nothing here. The changes of
section 15 were not expected to change the speed and nothing suggests they
did.

**What the figures say.**

- Faults cost 37% of the committed throughput (466 against 739).
- Measured as the caller sees it, the tail is where faults cost: p95 267 ms
  against 164 ms, p99 833 ms against 264 ms. The answering attempt alone
  (p99 384 ms) shows less than half of that.
- The p50 is lower with faults even end to end: 26 ms against 33 ms. The
  average number of connections waiting for a row lock is also lower, 23.4
  to 24.0 of 32 against 28.7. Guess, not tested: at any moment some of the
  64 clients are not in the queue for the fee account's row lock. They are
  pausing before a retry, waiting out the 2 s timeout for a response that
  was dropped, or waiting for a killed server to come back. The queue the
  others stand in is shorter, so an operation that meets no fault gets
  through sooner, and one that meets a fault waits much longer.

## 17. The commit-time balance check is not what keeps the fee account locked

The review pointed at `ledger_check_balanced`. It is a deferred constraint
trigger on `transactions` and on `entries`, for each row: a payment with
three entries fires it four times at COMMIT, two queries each, while the
transaction still holds its account row locks. Sections 6 and 10 left most
of the time a hot row stays locked unexplained, and this had never been
measured.

**Experiment** (10 December, 21:46 to 22:30, `scripts/measure.sh
trigger-cost`). Same procedure as section 16 without faults: 200,000 writes
on a fresh copy of the template, bracketed by the calibration. One variant
uses the copy as it is. The other first runs, on the copy only,

    DROP TRIGGER transactions_balanced ON transactions;
    DROP TRIGGER entries_balanced ON entries;

The script lists the triggers left on each copy before the run and the lists
are as intended for all seven attempts. Three rounds, the variants in turns
and in alternating order. The schema in the repository is unchanged.

| Round | Variant | Calibration before / after | Difference | | Committed/s | Per fee-account transaction | Write p50 / p99 | Waiting for a row lock (of 32) |
|---|---|---|---|---|---|---|---|---|
| 1 | with the check | 6004 / 6099 | 1.6% | valid | 766 | 1.536 ms | 32.3 / 251 ms | 28.8 |
| 1 | without | 5919 / 6021 | 1.7% | valid | 781 | 1.507 ms | 31.4 / 247 ms | 28.7 |
| 2 | without | 5941 / 5766 | 2.9% | valid | 783 | 1.502 ms | 31.0 / 246 ms | 28.6 |
| 2 | with, first attempt | 5719 / 6115 | 6.9% | discarded | 750 | 1.568 ms | 32.3 / 259 ms | 28.7 |
| 2 | with, second attempt | 5932 / 6034 | 1.7% | valid | 763 | 1.541 ms | 32.3 / 252 ms | 28.7 |
| 3 | with | 5907 / 6062 | 2.6% | valid | 764 | 1.540 ms | 32.6 / 251 ms | 28.7 |
| 3 | without | 6001 / 6060 | 1.0% | valid | 786 | 1.497 ms | 31.0 / 246 ms | 28.6 |

"Per fee-account transaction" is the elapsed time divided by the payments
and refunds committed (both touch the fee account, about 650 a second). With
28.7 connections always waiting for that row it is the time from one
transaction getting the row lock to the next one getting it. All seven
attempts passed verification; without the triggers reconciliation still
finds every transaction balanced, because the Go code builds them balanced.

**Result.** Median 764 writes/s with the check, 783 without: 2.5% more.
Per fee-account transaction 1.540 ms against 1.502 ms, so the check
accounts for about 0.04 ms of 1.54 ms. The review's suspicion is ruled out
as the main cause: 1.50 ms of the 1.54 are something else.

**How far to trust 2.5%.** It is smaller than the 10% below which sections
13 and 16 say a difference means nothing, and smaller than the spread of the
calibration in this session (5,766 to 6,099 over the valid runs, 6%). What
speaks for it: the runs were taken in turns, the three runs of each variant
agree within 0.6%, and the two groups do not overlap (763 to 766 against
781 to 786). So the direction is believed and the size is "2 to 3%". Three
rounds are not enough to say more.

**The 2.1 ms of section 6 is now about 1.5 ms.** Section 6 counted 470
payments a second on the smaller dataset before the statements were
batched. Counted the same way (payments only) these runs give 629 a second,
1.59 ms each.

**Decision.** The check stays. It is the only thing in the database that
stops an unbalanced commit, and removing it would buy 2 to 3%.

**What the sampler saw this time.** It now records the three busiest other
programs. Two things:

- macOS background jobs: `mediaanalysisd` took 1.8 to 2.8 cores from
  22:04:45 to 22:07:45 and `corespotlightd` and `duetexpertd` 0.7 to 1.8
  cores in four other samples. The `mediaanalysisd` burst covers the calibration before
  the discarded attempt (5,719, the lowest of the session) and the attempt's
  first two minutes. Guess: the unidentified 2 to 4 cores of section 16 were
  jobs of the same kind, which macOS starts when nobody is using the
  machine. Not verified; that session did not record program names.
- `ssh: ... colima/ssh.sock [mux]` used 0.3 of a core during the marketplace
  runs and 0.7 during the calibration. That is Lima's port forward: every
  byte between the server on the host and PostgreSQL in the virtual machine
  goes through an SSH tunnel. It is part of the path being measured, not
  another program, so the "about 0.3 cores" of other load reported in
  sections 13 and 16 is mostly this. Whether the tunnel adds to the time a
  hot row stays locked (each round trip under the lock crosses it twice) is
  not measured.

The reports are in `docs/results/2026-12-10-trigger-cost`.

## Open

- Whether the remaining lock waits in the marketplace profile are the popular
  merchants, and how to shorten the time a hot row stays locked. Ruled out
  as the main cause so far: the disk flush (section 6, weakly) and the
  commit-time balance check (section 17, 0.04 of 1.54 ms). Round trips are
  a good part of it (section 10).
- Whether Lima's SSH port forward between the host and PostgreSQL adds to
  each round trip (section 17). Running the server inside the virtual
  machine, or on Linux with PostgreSQL on the host network, would show it.
- What limits the database beyond 64 connections.
- Why identical binaries measured 8% apart forty minutes later (section 9).
  The final figures must be taken with the variants run in turns.
- Whether dead versions of the hot fee account row slow it down (raised in
  section 10; not the cause of the two slow runs there, not tested
  otherwise).
- What lowered the virtual machine to background priority while the game
  was running (section 12; Game Mode is a guess), and what caused the 8%
  drift of section 9 before the game was started.
- Whether vacuuming the template changes the figures (section 13: the two
  sets were not run in turns).
- The bracket rule does not catch the machine changing between two runs of
  one set (section 13, first set). Comparing each run's calibration with the
  set's first one would.
- Why the p50 is lower with faults than without, measured end to end
  (section 16; the shorter lock queue is measured, the cause is a guess).
- What used 2 to 4 cores for 35 minutes of the session of section 16
  (section 17 has a guess: macOS background jobs).
