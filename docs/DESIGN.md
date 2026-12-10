# Design

This document explains the decisions behind the ledger and what each one
costs. The code comments say what the code does; this says why.

## 1. The problem

A payment system has to answer "how much does this account hold?" and never be
wrong, while:

- clients time out and retry requests that actually succeeded,
- many requests touch the same account at once,
- the server can die at any instruction.

Getting any of these wrong creates or destroys money. The design goal is that
each failure mode is prevented by construction, enforced a second time by the
database, and then demonstrated by tests that inject the failure.

## 2. Data model

```
accounts         (id, name, currency, allow_negative, balance, created_at)
transactions     (id, description, reverses_id UNIQUE NULL, created_at)
entries          (id, transaction_id, account_id, currency, amount, created_at)
idempotency_keys (key, request_hash, response_code, response_body,
                  transaction_id, created_at, expires_at)
```

**Double entry.** Money is never "set"; it moves. A transfer of 100 from A to B
is one transaction with two entries, `-100` on A and `+100` on B. Entries of a
transaction always sum to zero, so the sum of all balances is always zero and
any discrepancy is detectable. Money enters the system from an account with
`allow_negative = true` (a funding account), which keeps that property.

**Signed integer amounts.** `amount` is a `BIGINT` in minor units (cents).
Positive adds to the account, negative takes from it. Floats cannot represent
0.1 exactly and would drift; integers cannot.

**Append-only.** Transactions and entries are never updated or deleted. A wrong
transfer is corrected by a *reversal*: a new transaction with every amount
negated and `reverses_id` pointing at the original. History stays complete,
which is what makes the ledger auditable. `UNIQUE (reverses_id)` limits a
transaction to one reversal.

**The balance column is a projection.** `entries` is the source of truth;
`accounts.balance` caches `SUM(entries.amount)` so reading a balance and
checking funds are O(1) instead of a scan over history. It is updated in the
same database transaction as the entries, so it cannot be observed out of
date. Reconciliation recomputes it from entries to prove that.

**IDs.** `acc_`/`txn_` plus 96 random bits. They are not guessable and reveal
no volume. Entry ids are a sequence because they are also the pagination
cursor.

## 3. Enforcing the invariants twice

The Go code checks every rule before it writes. The schema enforces the same
rules independently:

| Rule | Database mechanism |
|------|--------------------|
| Entries of a transaction sum to zero, at least two of them | `CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`, checked at `COMMIT` |
| No update or delete of ledger rows | `BEFORE UPDATE OR DELETE` and `BEFORE TRUNCATE` triggers |
| One reversal per transaction | `UNIQUE (reverses_id)` |
| Entry currency equals account currency | Composite foreign key `(account_id, currency)` |
| No forbidden negative balance | `CHECK (allow_negative OR balance >= 0)` |

The zero-sum check has to be deferred: after the first entry is inserted the
transaction is unbalanced by definition, so the check can only run once all
entries are in, which is at commit.

Why both layers: the Go checks give clear error messages and fail before any
write. The database checks do not depend on the Go code being right. When the
row lock was removed from the code as an experiment, the `CHECK` constraint
still stopped every overdraft.

Cost: the deferred trigger runs a small query per inserted row at commit. That
is paid on every transfer for a guarantee that should never fire.

## 4. Idempotency

Clients send an `Idempotency-Key` with each write and reuse it when they
retry. The server must run the operation once and return the first response to
every retry.

### The decision: one transaction

```
BEGIN
  INSERT INTO idempotency_keys (key, request_hash, ...) ON CONFLICT DO NOTHING
  -- inserted: the key is new, run the operation
  SAVEPOINT
    lock accounts, check funds, insert transaction + entries, update balances
  UPDATE idempotency_keys SET response_code, response_body
COMMIT
```

The idempotency record and the ledger write commit together or not at all.
Consider where the server can die:

| Crash point | State after crash | What the retry does |
|-------------|-------------------|---------------------|
| Before `COMMIT` | Nothing: PostgreSQL rolls back the open transaction | Finds no key, runs the transfer |
| After `COMMIT`, before the response is sent | Transfer and key both stored | Finds the key, replays the stored response |

There is no third state. If the key and the transfer were committed in two
transactions there would be: "transfer committed, key missing" (retry charges
twice) or "key committed, transfer missing" (retry replays a success that
never happened), depending on the order.

### Concurrent duplicates

Two requests with the same key arrive together. Both try to insert the key.
The primary key makes the second `INSERT` wait for the first transaction to
finish. If the first commits, the second sees a conflict, inserts nothing,
reads the stored response and replays it. If the first rolls back, the second
inserts the key and runs. No application-level lock or "in progress" status is
needed, because an uncommitted row is invisible to everyone else.

The wait is bounded by `lock_timeout`. A duplicate that waits too long gets
`409 idempotency_key_in_use` and retries.

### What is stored

- **Success** (2xx): stored and replayed.
- **Business refusal** (insufficient funds, unknown account, already
  reversed): also stored and replayed. This follows Stripe: the first outcome
  for a key is final. Any partial writes are undone with `ROLLBACK TO
  SAVEPOINT` while the key row is kept. A client that wants to try again after
  topping up uses a new key.
- **Infrastructure error** (database unreachable, timeout, bug): nothing is
  stored. The whole transaction is rolled back, so the retry starts clean.

### Key reuse

The server stores a SHA-256 of the route plus the decoded request. The same
key with a different request returns `422 idempotency_key_reuse` instead of
replaying an answer to a different question. Hashing the decoded request means
whitespace and field order do not matter.

### Expiry

A key is given an expiry time, `IDEMPOTENCY_TTL` after it was first used
(24 h by default), and a job in the server deletes expired keys once an
hour. Two things follow from doing it this way:

- **Expiry takes effect when the row is deleted, not when the time passes.**
  A request does not look at the expiry time. A key that has expired but has
  not been deleted yet is still replayed, so a key lives for the TTL plus up
  to one hour.
- **The job first runs when the process has been up for an hour.** A server
  that is restarted more often than that never deletes a key.

Once the row is gone the same key runs the operation again, so the TTL must
exceed the longest client retry window. The extra hour errs on the safe
side: a key is never forgotten early.

## 5. Concurrency

### Ordered row locks

A transfer locks the accounts it touches with `SELECT ... FOR UPDATE`, then
checks the balance, then writes. The lock makes "check, then write" atomic per
account: a second transfer on the same account waits and then reads the
committed balance.

Locks are always taken in ascending account id order. Without that rule,
`A->B` locks A and waits for B while `B->A` locks B and waits for A: a
deadlock. With it, both lock the smaller id first and one simply waits.

Removing the ordering as an experiment produced hundreds of deadlocks in the
opposing-transfers test; with it PostgreSQL reports none.

As a safety net, a transaction aborted with `deadlock_detected` or
`serialization_failure` is retried up to three times. Those aborts guarantee
nothing was committed, so the retry is safe.

### Why READ COMMITTED with row locks, not SERIALIZABLE

| | READ COMMITTED + `FOR UPDATE` | SERIALIZABLE |
|---|---|---|
| Conflicts | Second transaction waits | Second transaction aborts and must retry |
| Under contention | Throughput degrades smoothly | Retry storms on hot accounts |
| Correctness depends on | Every writer taking the lock (one code path, `post`) | Nothing in the application |

The ledger has a single write path, so the discipline is easy to keep, and
waiting is cheaper than retrying. SERIALIZABLE would be the safer choice in a
code base with many ad hoc write paths.

## 6. Reconciliation

`internal/recon` recomputes four checks from the tables in one REPEATABLE READ
snapshot:

1. entries of each currency sum to zero,
2. every transaction has at least two entries that sum to zero,
3. every balance equals the sum of the account's entries,
4. no account that forbids it is negative.

They overlap on purpose. A one-sided transaction with a matching balance
update passes check 3 and fails 1 and 2; a balance edited by hand passes 1 and
2 and fails 3.

Reconciliation proves the ledger is internally consistent. It cannot prove
that the right transfers happened: a transfer applied twice is perfectly
balanced. Detecting that needs an external record of what was requested, which
is what the chaos harness keeps. It also does not look at what a reversal
contains (section 8).

It reads every entry, so it takes as long as the ledger is big: 31 s at 52
million entries on the machine in FINDINGS.md. The periodic job in the server
and `cmd/recon` have no time limit. `GET /admin/reconciliation` is a request
like any other and needs one; it has its own, `RECON_TIMEOUT` (5 minutes by
default), because the limit for ordinary requests (`REQUEST_TIMEOUT`, 10 s)
is shorter than the check takes on a ledger of that size. For a large ledger
`cmd/recon` from cron is the better tool: no HTTP request has to stay open.

## 7. Error handling

| Kind | Example | Stored under the key | Client should |
|------|---------|----------------------|---------------|
| Business refusal | `insufficient_funds` | Yes | Not retry with the same key |
| Contention | `idempotency_key_in_use`, `lock_timeout` | No | Retry with the same key |
| Infrastructure | `database_unavailable`, `timeout`, `internal_error` | No | Retry with the same key |

Connection errors are not retried inside the server. If the connection drops
while `COMMIT` is in flight the outcome is unknown, and only the client's
retry, with its key, resolves it safely.

## 8. Limitations and what would come next

- **Hot accounts.** Every transfer touching one account queues on one row
  lock, so an account that takes part in every transfer (a fee account) caps
  throughput. Options: batch its entries, or give it several sub-accounts and
  spread writes across them.
- **Single node.** One PostgreSQL primary. Sharding by account would need a
  saga or two-phase commit for transfers that cross shards.
- **One currency per transaction.** The schema already allows several
  currencies in one transaction as long as each sums to zero; the service does
  not expose that yet.
- **Round trips.** A transfer is about ten statements. Folding them into fewer
  statements or a stored procedure would cut latency at the cost of
  readability.
- **Raw SQL can append to an old transaction.** The database rejects any
  change to existing rows and any unbalanced commit, but a client writing SQL
  directly could add a balanced pair of entries to an existing transaction.
  The service has no such code path.
- **The database's checks bind only a role that cannot switch them off.**
  "Enforced by the database" (section 3) holds against a role that is neither
  a superuser nor the owner of the tables. A superuser or the owner can
  disable a trigger (`ALTER TABLE ... DISABLE TRIGGER`) or drop a constraint,
  and a superuser can skip all triggers for a session
  (`SET session_replication_role = replica`); with either, an entry can be
  deleted and a one-sided transaction committed. A role with only `SELECT`,
  `INSERT`, `UPDATE` and `DELETE` on the tables is refused both. In this
  repository the service connects as `postgres`, a superuser that also owns
  the tables, so here the second layer protects against bugs in the Go code
  and against mistakes made with plain SQL, not against someone who sets out
  to get around it. A deployment would create the schema as one role and run
  the service as another that has only those four privileges.
- **Only the Go code checks what a reversal contains.** The database
  guarantees that a transaction is reversed at most once and that the
  reversal balances. That its entries are the original's with the signs
  flipped is checked nowhere but in `ledger.Reverse`: a client writing SQL
  can commit a "reversal" that moves other amounts between other accounts,
  and reconciliation, which checks each transaction on its own, reports
  nothing.
- **No authentication or tenants.** Keys are global. A multi-tenant version
  would scope keys and accounts per tenant.
