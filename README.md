# ledger

An idempotent double-entry ledger service in Go and PostgreSQL.

It does one thing: move money between accounts so that the books stay correct
when clients retry, when requests race each other, and when the server is
killed in the middle of a transfer. The repository contains the service and the
tools that try to break it.

```
client ──► HTTP API ──► idempotency layer ──► ledger core ──► PostgreSQL
                         (one database transaction covers both)
```

## What it guarantees

| # | Invariant | Enforced by |
|---|-----------|-------------|
| 1 | Every transaction has at least two entries and they sum to zero | Go code, and a deferred constraint trigger that runs at `COMMIT` |
| 2 | Transactions and entries are never updated or deleted; a mistake is fixed by a reversal, and a transaction can be reversed once | Triggers that reject `UPDATE`/`DELETE`/`TRUNCATE`; `UNIQUE (reverses_id)` |
| 3 | An account's balance equals the sum of its entries | Balance and entries are written in the same database transaction; reconciliation recomputes it |
| 4 | An account that may not go negative never does | Row lock + balance check in Go; `CHECK` constraint in the schema |
| 5 | A request retried with the same `Idempotency-Key` is executed once and gets the first response back | Idempotency record committed in the same database transaction as the ledger write |

Invariants 1, 2 and 4 hold even for a client that bypasses the service and
writes SQL by hand, as long as its database role can not switch the checks
off: a superuser or the owner of the tables can disable a trigger. The tests
in `internal/ledger/schema_test.go` write such SQL. Two limits to know about:
the service in this repository itself connects as the superuser `postgres`,
and that a reversal's entries mirror the original's is checked by the Go code
only. Both are spelled out under "Limitations" in
[docs/DESIGN.md](docs/DESIGN.md).

## Quick start

Requires Go and Docker.

```sh
make db          # PostgreSQL 16 in Docker
make run         # server on :8080 (applies the schema on startup)
```

Or without Go, everything in containers (the image is 29 MB and runs as a
non-root user):

```sh
docker compose up --build   # PostgreSQL 16 and the server on :8080
```

```sh
# A funding account (may go negative) and a customer account.
curl -s -X POST localhost:8080/accounts -d '{"name":"funding","currency":"USD","allow_negative":true}'
curl -s -X POST localhost:8080/accounts -d '{"name":"alice","currency":"USD"}'

# Move $10.00. Amounts are integers in minor units (cents).
curl -s -X POST localhost:8080/transfers \
  -H 'Idempotency-Key: 6f1c1a52-fund-alice' \
  -d '{"from_account_id":"acc_...","to_account_id":"acc_...","amount":1000,"currency":"USD"}'

# Send the same request again: same response, header "Idempotent-Replayed: true",
# and the money has moved once.
```

## API

| Method | Path | Notes |
|--------|------|-------|
| `POST` | `/accounts` | Body: `name`, `currency`, `allow_negative`. `Idempotency-Key` optional. |
| `GET`  | `/accounts/{id}` | |
| `GET`  | `/accounts/{id}/balance` | |
| `GET`  | `/accounts/{id}/entries?limit=&cursor=` | Newest first, keyset pagination. |
| `POST` | `/transfers` | Body: `from_account_id`, `to_account_id`, `amount`, `currency`, `description`. `Idempotency-Key` required. |
| `POST` | `/transactions` | Body: `description`, `entries` (2 to 100 of `account_id`, signed `amount`). For transactions with more than two sides, such as a payment split between a merchant and a fee account. `Idempotency-Key` required. |
| `POST` | `/transactions/{id}/reverse` | Posts the mirror-image transaction. `Idempotency-Key` required. |
| `GET`  | `/transactions/{id}` | |
| `GET`  | `/admin/reconciliation` | Runs all invariant checks and returns the report. Reads every entry (31 s at 52 million), so it has its own time limit, `RECON_TIMEOUT`, 5 minutes by default. For a large ledger run `cmd/recon` from cron instead. |
| `GET`  | `/healthz` | |

Errors look like `{"error":{"code":"insufficient_funds","message":"..."}}`.

| Status | Codes | Retry? |
|--------|-------|--------|
| 400 | `invalid_request`, `idempotency_key_required` | No |
| 404 | `account_not_found`, `transaction_not_found` | No |
| 409 | `already_reversed` | No |
| 409 | `idempotency_key_in_use` | Yes, same key |
| 422 | `insufficient_funds`, `currency_mismatch`, `cannot_reverse_reversal` | No (use a new key to try again) |
| 422 | `idempotency_key_reuse` (same key, different request) | No |
| 503 | `lock_timeout`, `timeout`, `database_unavailable` | Yes, same key |

## How correctness is checked

```sh
make test         # unit + integration tests against real PostgreSQL, with -race
make chaos-smoke  # 5,000 transfers with faults, 8 to 13 s on an Apple M5 Max
make chaos        # 1,000,000 transfers with faults
make bench        # 200,000 transfers, no faults: throughput and latency
```

The three chaos targets drop and recreate a scratch database, `ledger_chaos`,
so every run starts from the same empty state. They do not touch the `ledger`
database.

**Tests** (`make test`) cover the ledger rules, the schema's own defences
(raw SQL that tries to break each invariant), concurrency (opposing transfers,
racing withdrawals, racing reversals), idempotency (replay, concurrent
duplicates, key reuse, crash before commit) and a model-based property test
that compares the ledger against an in-memory model after every random step.

**The chaos harness** (`cmd/chaos`) starts the real server binary, puts
[Toxiproxy](https://github.com/Shopify/toxiproxy) between the clients and the
server and between the server and PostgreSQL, and sends concurrent transfers
while it:

- kills the server with `SIGKILL` and restarts it,
- loses requests before they reach the server,
- loses responses after the server has committed,
- slows the link between the server and PostgreSQL down until clients time
  out and retry while their first attempt is still running,
- cuts that link, closing every database connection at once,
- has PostgreSQL terminate the server's connections,
- sends the same request three times at once, and reuses keys with a different body.

Each transfer is retried with its key until the server gives a definitive
answer. Afterwards the harness reads the database directly and requires:
balances equal to its own bookkeeping to the cent, no transfer committed twice,
no acknowledged transfer missing, and a clean reconciliation.

A run only counts if it tested what it was set up to test. If a fault is
switched on and did not happen once, the harness reports the run as `INVALID`
and exits with an error, even though the ledger checked out.

The harness is checked too: with the idempotency layer switched off in the
server, the same run fails with duplicate transfers and balance drift.

**Data and workload shape.** A benchmark on an empty database with a handful
of accounts says little, so the harness loads a dataset before it starts the
clock, and has two workload profiles:

- `-profile uniform` (default): two-party transfers between accounts chosen
  with equal probability. Good for isolating one variable.
- `-profile marketplace`: a payments platform. Customers pay merchants and the
  platform takes a fee (one transaction, three entries); a few merchants get
  most of the traffic (Zipfian, the YCSB default constant 0.99); top-ups,
  customer-to-customer transfers, refunds and read requests are mixed in. The
  dataset has customers, merchants and a year of payment history, for example
  `-customers 1000000 -merchants 1000 -history 10000000`.

`-dataset NAME` keeps a loaded dataset so later runs reuse it. The mix,
skew and amount distribution are modelling assumptions; they are listed at the
top of `cmd/chaos/profiles.go`.

### Results

Measured on 10 December 2026 with `scripts/measure.sh`; nothing here is an
estimate. `marketplace` profile on a dataset of 1,000,000 customers, 1,000
merchants, one fee account and 10,000,000 past payments (1,001,002 accounts,
21,000,000 transactions, 52,000,000 entries, 13 GB). Every run started from an
identical copy of that database.

**Correctness with faults.** Three runs of 500,000 write operations each, all
faults switched on:

| | Total of the three runs |
|---|---|
| Write operations | 1,500,000 (1,470,094 committed, 29,906 refused for insufficient funds) |
| Faults injected | 158,112 |
| - server killed with `SIGKILL` | 590 |
| - requests lost before the server | 50,217 |
| - responses lost after the commit | 100,351 |
| - database connections terminated by PostgreSQL | 6,470 |
| - database link cut / slowed down | 287 / 197 |
| Client retries | 354,533 |
| Requests sent three times at once | 75,429 groups |
| Balance drift | 0 cents across 1,001,001 accounts |
| Transfers committed twice | 0 |
| Acknowledged transfers missing | 0 |
| Server answered 500 | 0 times |
| Reconciliation | clean in all three runs |

**Speed.** Median of three runs, range in brackets. One node; the server, the
load generator and PostgreSQL share one machine.

| | No faults (200,000 writes per run) | With faults (500,000 writes per run) |
|---|---|---|
| Committed writes/s | 739 (729 to 739) | 466 (462 to 470) |
| Write latency, end to end, p50 / p95 / p99 | 33 / 164 / 264 ms | 26 / 267 / 833 ms |
| Write latency, answering attempt only, p50 / p99 | the same | 25 / 384 ms |
| Reads/s, at the same time | 1,477 | 913 |
| Read latency p50 / p99 | 14 ms / 31 ms | 18 ms / 41 ms |

"Committed" counts transfers that were written. With faults the harness also
sends overdrafts that must be refused (2% of the operations); counting those
answers too gives 475 operations/s. "End to end" runs from the first time the
client sends an operation until it has a definite answer, so it includes
failed attempts, the client's 2 s timeout and the pauses between retries.
"Answering attempt only" is the one request that got the answer; it is what a
server-side latency graph would show, and it hides most of what a fault costs
the caller (p99 384 ms against 833 ms).

What limits the throughput is the single fee account that every payment
credits: on average 23 to 29 of the server's 32 database connections were
waiting for a row lock (see "hot accounts" in
[docs/DESIGN.md](docs/DESIGN.md)).

**Conditions.** Apple M5 Max (18 cores, 64 GB), macOS 27.2; Go 1.27.3;
PostgreSQL 16.16 with default settings (`fsync` and `synchronous_commit` on)
in Docker, in a Colima virtual machine with 8 CPUs and 8 GB; 64 concurrent
clients, 32 database connections, two reads after every write. Nobody was
using the machine, but other programs still took 2 to 4 cores for about 35
of the first 45 minutes (all of the runs without faults and most of the first
run with faults) and about 0.3 cores after that. A fixed short benchmark ran
before and after every run, and a run was discarded and repeated when the two
differed by more than 5%; that happened to one of seven attempts. Over the
whole session the benchmark ranged from 5,594 to 6,109 transfers/s, so
differences of less than about 10% between these figures and a rerun mean
nothing. [docs/FINDINGS.md](docs/FINDINGS.md), section 16, lists every run,
and section 13 has two earlier sets taken on 7 December with an older version
of the harness.

The reports these figures were read from are in
[docs/results/2026-12-10](docs/results/2026-12-10). Each run of the harness
writes `results/chaos-<run>.json` with the full configuration, environment
and counters.

## Layout

```
cmd/server/        HTTP server
cmd/chaos/         load and fault-injection harness
cmd/recon/         one-shot reconciliation for cron or CI
internal/ledger/   accounts, transactions, reversals: the accounting rules
internal/idem/     idempotency keys
internal/recon/    invariant checks recomputed from the tables
internal/api/      HTTP handlers
internal/store/    connection pool, migrations, transaction helper
internal/testdb/   PostgreSQL in Docker for the tests, a fresh database for each test
migrations/        SQL schema (embedded in the binary)
docs/              DESIGN.md, TESTING.md, FINDINGS.md
Makefile           the targets used in this README (`make help` lists them)
Dockerfile         the server image: static binary on distroless
docker-compose.yml PostgreSQL and the server together
.github/workflows/ CI: gofmt, go vet, tests with -race, the Docker image build, a short chaos run
```

The server has one dependency: `pgx`, the PostgreSQL driver and connection
pool, used through its native interface. The chaos harness also uses
Toxiproxy, compiled into the harness binary, and the tests use
testcontainers-go to start PostgreSQL; nothing has to be installed besides Go
and Docker.

## Design notes

[docs/DESIGN.md](docs/DESIGN.md) explains the decisions and their trade-offs:
why the idempotency record shares a transaction with the ledger write, why
ordered row locks under READ COMMITTED instead of SERIALIZABLE, why the balance
is stored at all, and what this design does not handle (hot accounts,
sharding).

[docs/TESTING.md](docs/TESTING.md) describes each test layer and what the
fault injection does and does not cover.

[docs/FINDINGS.md](docs/FINDINGS.md) is the lab notebook: what was measured,
which guesses turned out wrong, and the bugs found along the way.

## License

MIT. See [LICENSE](LICENSE).
