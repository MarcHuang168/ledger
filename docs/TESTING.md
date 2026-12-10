# Testing

The claim under test: under retries, concurrency and crashes, no money is
created, destroyed or moved twice. Each layer below attacks that claim from a
different side.

## Running

```sh
make test         # everything in this document except the chaos harness
make db           # PostgreSQL in Docker, for the chaos targets below
make chaos-smoke  # short fault-injection run
make chaos        # long fault-injection run (TRANSFERS=1000000)
make bench        # no faults: throughput and latency
```

`chaos-smoke`, `chaos` and `bench` run on a scratch database (`ledger_chaos`)
that the Makefile drops and recreates first. `chaos-smoke` injects each kind
of fault about once a second instead of every 5 to 13 s, because the whole
run lasts only about ten seconds. CI runs `make lint`, `make test` and
`make chaos-smoke` on every push.

Tests need a real PostgreSQL and start it themselves, in Docker, with
testcontainers-go: one container per package, started by the first test that
needs a database and removed when the package's tests are done. Only Docker
has to be running. To use a PostgreSQL that is already running instead, set
`LEDGER_TEST_DATABASE_URL`. Without either the tests fail rather than skip.

There are no mocks: row locks, constraints, triggers and isolation levels are
the things being tested. Each test creates its own database and drops it
afterwards, because append-only tables cannot be cleaned between tests.

## Layers

### 1. Ledger rules — `internal/ledger/ledger_test.go`

Transfers, every refusal (insufficient funds, unknown account, currency
mismatch, bad amounts), reversals (once only, not of a reversal, refused when
the money has been spent), multi-leg transactions, overflow, pagination.

### 2. The schema on its own — `internal/ledger/schema_test.go`

Raw SQL, bypassing the Go code, tries to: update, delete and truncate ledger
rows; commit a transaction that does not sum to zero, has one entry, or has
none; append an entry to an existing transaction; write a USD entry on a EUR
account; set a negative balance; reverse a transaction twice. The database
must reject each one with the expected SQLSTATE.

### 3. Concurrency — `internal/ledger/concurrency_test.go`

| Test | Setup | Must hold |
|------|-------|-----------|
| Opposing transfers | 16 workers, half A->B, half B->A | No errors, no deadlock, balances unchanged |
| Racing withdrawals | 100 withdrawals of 10 from a balance of 500 | Exactly 50 succeed, balance ends at 0 |
| Random transfers | 32 workers over 8 accounts | Total money unchanged, no negative balance, reconciliation clean |
| Racing reversals | 20 reversals of one transaction | Exactly 1 succeeds |

### 4. Model-based property test — `internal/ledger/property_test.go`

A seeded random sequence of account creations, transfers and reversals is
applied to the ledger and to an in-memory model. After every step the outcome
(success or the specific refusal) and every balance must match the model.
A failure prints the seed and step.

### 5. Idempotency — `internal/idem/idem_test.go`, `internal/api/api_test.go`

Replay returns the first response byte for byte; the same key with a different
body is refused; a refusal is stored and replayed even after it would succeed;
an operation that errors leaves no key behind (the crash-before-commit case);
50 concurrent duplicates run the operation once; a duplicate gives up after
the lock timeout; expired keys are purged. The API tests repeat the important
cases over real HTTP. They also send text PostgreSQL cannot store (a NUL byte,
invalid UTF-8) in the body, the path and the key, which must be refused with
400 and not reported as an internal error, and check that reconciliation is
not cut off by the time limit for ordinary requests.

### 6. Reconciliation — `internal/recon/recon_test.go`

Corrupts the data on purpose (after disabling the protections as a superuser)
and checks that each kind of corruption is reported by the right check.

### 7. Chaos harness — `cmd/chaos`

Runs the real server binary as a child process with
[Toxiproxy](https://github.com/Shopify/toxiproxy) on both sides of it:

```
load generator ──► api ───────────────┐
               ──► api-lose-request ──┼──► ledger server ──► db ──► PostgreSQL
               ──► api-lose-response ─┘
```

Toxiproxy is compiled into the harness and driven through its HTTP API. It
works on TCP connections, not HTTP requests, so a single request is lost by
sending it through a proxy that loses everything: a `limit_data` toxic of
zero bytes closes the connection at the first byte that tries to pass. The
load generator picks the proxy for each attempt; its retry logic only sees a
broken connection.

| Fault | How | What it exercises |
|-------|-----|-------------------|
| Process crash | `SIGKILL` at random intervals, then restart | Atomicity: a transfer in flight is all or nothing |
| Lost request | `limit_data` of 0 bytes on the way to the server | Client retry of something that never ran |
| Lost response | `limit_data` of 0 bytes on the way back: the server handles the request and commits, the answer is discarded | Client retry of something that already committed |
| Slow database link | `latency` toxic (150 ms +/- 75 ms on every answer from PostgreSQL) for 3 s at a time | Row locks held for longer, queues behind them, and clients that time out and retry while the first attempt is still running |
| Database link cut | The `db` proxy is disabled for 300 ms: every connection closes at once without a word from PostgreSQL, new ones are refused | Connection loss at any point, including a `COMMIT` on the wire whose outcome the server cannot know |
| DB disconnect | `pg_terminate_backend` on about half the server's connections | Mid-transaction connection loss with an error message from PostgreSQL |
| Duplicate requests | 3 concurrent copies with one key | Concurrent claim of a key |
| Key reuse | Same key, different amount | Must be refused, not replayed |
| Overdraft | Transfers larger than all the money in the system | Must be refused |
| Contention | A share of traffic alternates A->B and B->A on two accounts | Lock ordering |

Every transfer is retried until the answer is definitive (201 or a business
refusal). The harness applies acknowledged transfers to its own table of
expected balances. At the end it queries PostgreSQL directly and the run
passes only if:

- every account's balance equals the expected balance (drift = 0),
- no transfer description appears on two transactions (duplicates = 0),
- every acknowledged transfer exists (lost = 0),
- duplicates of a request all received the same response,
- the server never answered 500, to a write or to a read: an outage it can
  name is a 503, so a 500 is a bug even if the retry then succeeded,
- reconciliation is clean.

Duplicates are found by a unique marker in each transaction's description, not
through the idempotency table, so the check does not rely on the mechanism it
is testing.

A run has three possible verdicts:

| Verdict | Exit status | Meaning |
|---------|-------------|---------|
| `PASS` | 0 | Every check above holds, and every fault that was switched on happened at least once |
| `FAIL` | 1 | A check does not hold: the ledger is wrong |
| `INVALID` | 3 | The checks hold, but a fault that was switched on never happened, or a request sent through a lossy proxy was answered, so the run did not test what it was set up to test |

`INVALID` exists because a short run can end before the first kill and would
otherwise report success (FINDINGS.md, section 8). Make the run longer or the
faults more frequent (`-kill-every`, `-db-kill-every`, `-db-cut-every`,
`-db-slow-every`).

With `-no-faults` there is no proxy at all: the load generator talks to the
server and the server to PostgreSQL directly, so the benchmark measures the
service and not Toxiproxy.

**What the report measures.** Throughput is given twice: operations resolved
per second (every operation that got its definitive answer, the refused
overdraft probes included) and committed per second (only those that moved
money). The latency of a write is given twice as well. *End to end* runs from
the first attempt to the definitive answer, with the failed attempts and the
pauses before each retry in it: what a client waits. *Last attempt* is the
answering attempt alone: how fast the server is when it does answer. Without
faults the two are the same.

The fault injectors have tests of their own (`cmd/chaos/faults_test.go`): a
lost request must never reach a counting backend, a lost response must come
from a request the backend handled to the end, a slow period must slow an
open connection down and a cut must break it, and both must be gone when the
fault loop ends.

### Dataset and workload profiles

Before the clock starts the harness loads a dataset with set-based SQL:
accounts with opening balances and, for the marketplace profile, past payments
spread over a year. The load goes through the same triggers and constraints as
live traffic, and the final reconciliation covers the loaded rows. A dataset
named with `-dataset` is reused by later runs.

| Profile | Operations | Account choice |
|---------|------------|----------------|
| `uniform` | Two-party transfers; optional share between two hot accounts | Equal probability |
| `marketplace` | 82% payments (customer -> merchant + fee account, three entries), 8% top-ups, 7% customer-to-customer, 3% refunds; plus read requests after each write | Merchants Zipfian 0.99, customers Zipfian 0.5 |

The marketplace numbers are assumptions chosen to resemble a payments
platform, not measurements of one. Every payment credits the single fee
account, which makes it a hot row by design: that is the realistic case the
"hot accounts" limitation in DESIGN.md is about.

### Taking the figures in the README

`scripts/measure.sh` produces them, in three steps:

```sh
make db build
scripts/measure.sh load       # 1,000,000 customers, 1,000 merchants, 10,000,000 past payments
scripts/measure.sh nofaults   # 3 runs of 200,000 writes, no faults
scripts/measure.sh faults     # 3 runs of 500,000 writes, every fault on
```

Two rules make the runs comparable; both come from measurements that went
wrong (FINDINGS.md, sections 9 and 12).

- **Same start.** The dataset is loaded once into a template database. Every
  run works on a copy made with `CREATE DATABASE ... TEMPLATE`. Loading again
  for each run would give each one different data, because the loader uses
  random numbers. The template is vacuumed and frozen after loading, so no
  copy starts with cleanup work left over from the load.
- **Same machine state.** A fixed short benchmark (`uniform` profile, 2,000
  accounts, 200,000 transfers, no faults) runs before and after every run. If
  the two differ by more than 5%, something else was using the machine: the
  run is discarded and repeated. The benchmark itself varies by a few percent
  on a machine that is in use, so after two discarded runs in a row the limit
  becomes 8% for the rest of the session. `summary.tsv` lists every attempt,
  including the discarded ones, and the limit each was judged by.

`scripts/measure.sh trigger-cost` is an experiment, not part of the README
figures: it takes the no-fault measurement in turns on a copy as it is and
on a copy with the commit-time balance triggers dropped (FINDINGS.md,
section 17).

## Do the tests fail when the code is wrong?

Three mutations were applied to check that the tests can fail:

| Mutation | Result |
|----------|--------|
| Remove `FOR UPDATE` from the account lock | Racing-withdrawals and random-transfers tests fail (the database `CHECK` rejects the overdrafts) |
| Lock accounts in request order instead of sorted order | Opposing-transfers test stalls on repeated PostgreSQL deadlocks |
| Ignore the `Idempotency-Key` in the HTTP handler | Chaos run fails: duplicate transfers and balance drift, while reconciliation stays clean |

The last row is the reason the harness keeps its own model: a transfer applied
twice is still a perfectly balanced ledger.

## Not covered

- PostgreSQL itself losing committed data (power loss with `fsync` off, disk
  corruption). The service relies on PostgreSQL's durability.
- A network that goes silent instead of closing connections (packets dropped,
  nothing reset). The harness cuts the database link by closing connections,
  which the server notices at once. Toxiproxy's `timeout` toxic can do the
  silent kind; it is not used yet.
- More than one server process. Nothing in the design prevents running
  several, since all coordination happens in the database, but the harness
  runs one.
- Idempotency keys expiring while a client is still retrying.
