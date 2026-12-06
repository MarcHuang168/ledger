# Testing

The claim under test: under retries, concurrency and crashes, no money is
created, destroyed or moved twice. Each layer below attacks that claim from a
different side.

## Running

```sh
make db           # PostgreSQL in Docker
make test         # everything in this document except the chaos harness
make chaos-smoke  # short fault-injection run
make chaos        # long fault-injection run (TRANSFERS=1000000)
make bench        # no faults: throughput and latency
```

`chaos-smoke`, `chaos` and `bench` run on a scratch database (`ledger_chaos`)
that the Makefile drops and recreates first. `chaos-smoke` kills the server
and its database connections about once a second instead of every 5 s and
7 s, because the whole run lasts only a few seconds. CI runs `make lint`,
`make test` and `make chaos-smoke` on every push.

Tests need a real PostgreSQL and take its address from
`LEDGER_TEST_DATABASE_URL` (the Makefile sets it). There are no mocks: row
locks, constraints, triggers and isolation levels are the things being tested.
Each test creates its own database and drops it afterwards, because
append-only tables cannot be cleaned between tests.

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
cases over real HTTP.

### 6. Reconciliation — `internal/recon/recon_test.go`

Corrupts the data on purpose (after disabling the protections as a superuser)
and checks that each kind of corruption is reported by the right check.

### 7. Chaos harness — `cmd/chaos`

Runs the real server binary as a child process and drives it through an
in-process fault proxy.

| Fault | How | What it exercises |
|-------|-----|-------------------|
| Process crash | `SIGKILL` at random intervals, then restart | Atomicity: a transfer in flight is all or nothing |
| Lost request | Proxy closes the connection before forwarding | Client retry of something that never ran |
| Lost response | Proxy forwards, waits for the server, then closes the connection | Client retry of something that already committed |
| DB disconnect | `pg_terminate_backend` on about half the server's connections | Mid-transaction connection loss |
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
- reconciliation is clean.

Duplicates are found by a unique marker in each transaction's description, not
through the idempotency table, so the check does not rely on the mechanism it
is testing.

A run has three possible verdicts:

| Verdict | Exit status | Meaning |
|---------|-------------|---------|
| `PASS` | 0 | Every check above holds, and every fault that was switched on happened at least once |
| `FAIL` | 1 | A check does not hold: the ledger is wrong |
| `INVALID` | 3 | The checks hold, but server kills or database disconnects were switched on and never happened, so the run did not test them |

`INVALID` exists because a short run can end before the first kill and would
otherwise report success (FINDINGS.md, section 8). Make the run longer or the
faults more frequent (`-kill-every`, `-db-kill-every`).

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
- Network partitions between the server and the database beyond terminated
  connections.
- More than one server process. Nothing in the design prevents running
  several, since all coordination happens in the database, but the harness
  runs one.
- Idempotency keys expiring while a client is still retrying.
