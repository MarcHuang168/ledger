package main

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/store"
)

// A dataset is the population the workload runs against: accounts with
// opening balances and, for the marketplace profile, a history of past
// payments. A benchmark on an empty database measures a system no one runs:
// tiny indexes, everything in memory, no statement to page through. So the
// harness loads the data first, and only then starts the clock.
//
// The data is written with set-based SQL, not through the HTTP API: a million
// accounts would take most of an hour one request at a time. Nothing is
// switched off for the load. Every seeded transaction passes the same
// triggers and constraints as live traffic, and the reconciliation at the end
// of the run covers the seeded rows too.
//
// A dataset is identified by its name, which is part of every account id. A
// run started with the same -dataset name finds the accounts already there
// and reuses them, so several runs can share one expensive load.
type dataset struct {
	name      string
	customers int
	merchants int // 0 for the uniform profile, which has customers only
	// fees is the number of accounts the platform's fee income is spread
	// over. 1 is the natural model, and makes that account part of every
	// payment. More than 1 splits it into sub-accounts, each used by a fixed
	// share of the customers. 0 for the uniform profile.
	fees int
}

var datasetNameRE = regexp.MustCompile(`^[a-z0-9]{1,16}$`)

// seedBatch is how many accounts or historical payments one database
// transaction of the loader writes.
const seedBatch = 20_000

// Accounts are addressed by index inside the harness:
//
//	[0, customers)                              customers
//	[customers, customers+merchants)            merchants
//	[customers+merchants, ... +fees)            the platform's fee accounts
//
// The funding account ("world") has no index: it is allowed to go negative
// and is only checked through the net balance of the whole dataset.

func (d dataset) size() int           { return d.customers + d.merchants + d.fees }
func (d dataset) merchant(i int) int  { return d.customers + i }
func (d dataset) worldID() string     { return "acc_" + d.name + "world" }
func (d dataset) namePattern() string { return "chaos-" + d.name + "-%" }

// feeFor returns the fee account that collects the fees of a customer's
// payments.
func (d dataset) feeFor(customer int) int {
	return d.customers + d.merchants + customer%d.fees
}

// id returns the account id for an index.
func (d dataset) id(index int) string {
	switch {
	case index < d.customers:
		return fmt.Sprintf("acc_%sc%09d", d.name, index)
	case index < d.customers+d.merchants:
		return fmt.Sprintf("acc_%sm%09d", d.name, index-d.customers)
	case d.fees == 1:
		return "acc_" + d.name + "fee"
	default:
		return fmt.Sprintf("acc_%sf%03d", d.name, index-d.customers-d.merchants)
	}
}

// indexOf is the inverse of id.
func (d dataset) indexOf(id string) (int, bool) {
	rest, ok := strings.CutPrefix(id, "acc_"+d.name)
	if !ok {
		return 0, false
	}
	if rest == "fee" && d.fees == 1 {
		return d.customers + d.merchants, true
	}
	if len(rest) < 2 {
		return 0, false
	}
	n, err := strconv.Atoi(rest[1:])
	if err != nil {
		return 0, false
	}
	switch {
	case rest[0] == 'c' && len(rest) == 10 && n < d.customers:
		return n, true
	case rest[0] == 'm' && len(rest) == 10 && n < d.merchants:
		return d.merchant(n), true
	case rest[0] == 'f' && len(rest) == 4 && d.fees > 1 && n < d.fees:
		return d.customers + d.merchants + n, true
	}
	return 0, false
}

// seed loads the dataset unless it is already in the database. It reports
// whether an existing dataset was reused.
func (d dataset) seed(ctx context.Context, db *pgxpool.Pool, initialBalance int64, historyPayments int) (reused bool, err error) {
	var existing int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM accounts WHERE name LIKE $1`, d.namePattern()).Scan(&existing); err != nil {
		return false, err
	}
	switch {
	case existing == d.size()+1: // +1 for the funding account
		fmt.Printf("dataset %q: reusing %d existing accounts\n", d.name, existing)
		return true, nil
	case existing != 0:
		return false, fmt.Errorf("dataset %q exists with %d accounts but this run needs %d: use another -dataset name or the same sizes",
			d.name, existing, d.size()+1)
	}

	start := time.Now()
	fmt.Printf("dataset %q: loading %d customers, %d merchants, %d fee accounts, %d historical payments\n",
		d.name, d.customers, d.merchants, d.fees, historyPayments)

	// The dataset name is validated against datasetNameRE and every other
	// value below is an integer, so building the SQL with Sprintf is safe.
	n := d.name

	// Funding account, fee account, merchants.
	err = store.InTx(ctx, db, func(tx pgx.Tx) error {
		statements := []string{fmt.Sprintf(`
			INSERT INTO accounts (id, name, currency, allow_negative)
			VALUES ('acc_%[1]sworld', 'chaos-%[1]s-world', 'USD', TRUE)`, n)}
		if d.merchants > 0 {
			feeAccounts := fmt.Sprintf(`
					INSERT INTO accounts (id, name, currency)
					VALUES ('acc_%[1]sfee', 'chaos-%[1]s-fee', 'USD')`, n)
			if d.fees > 1 {
				feeAccounts = fmt.Sprintf(`
					INSERT INTO accounts (id, name, currency)
					SELECT 'acc_%[1]sf' || lpad(i::text, 3, '0'), 'chaos-%[1]s-f-' || i, 'USD'
					FROM generate_series(0, %[2]d) AS i`, n, d.fees-1)
			}
			statements = append(statements,
				feeAccounts,
				fmt.Sprintf(`
					INSERT INTO accounts (id, name, currency)
					SELECT 'acc_%[1]sm' || lpad(i::text, 9, '0'), 'chaos-%[1]s-m-' || i, 'USD'
					FROM generate_series(0, %[2]d) AS i`, n, d.merchants-1))
		}
		return execAll(ctx, tx, statements)
	})
	if err != nil {
		return false, fmt.Errorf("seed accounts: %w", err)
	}

	// Customers, each with an opening balance paid by the funding account.
	// The balance column and the entries are written in the same database
	// transaction, exactly as the service does it.
	for first := 0; first < d.customers; first += seedBatch {
		last := min(first+seedBatch, d.customers) - 1
		err := store.InTx(ctx, db, func(tx pgx.Tx) error {
			return execAll(ctx, tx, []string{
				fmt.Sprintf(`
					INSERT INTO accounts (id, name, currency, balance)
					SELECT 'acc_%[1]sc' || lpad(i::text, 9, '0'), 'chaos-%[1]s-c-' || i, 'USD', %[4]d
					FROM generate_series(%[2]d, %[3]d) AS i`, n, first, last, initialBalance),
				fmt.Sprintf(`
					INSERT INTO transactions (id, description)
					SELECT 'txn_%[1]sf' || lpad(i::text, 9, '0'), 'seed: opening balance'
					FROM generate_series(%[2]d, %[3]d) AS i`, n, first, last),
				fmt.Sprintf(`
					INSERT INTO entries (transaction_id, account_id, currency, amount)
					SELECT 'txn_%[1]sf' || lpad(i::text, 9, '0'), 'acc_%[1]sworld', 'USD', -%[4]d
					FROM generate_series(%[2]d, %[3]d) AS i
					UNION ALL
					SELECT 'txn_%[1]sf' || lpad(i::text, 9, '0'), 'acc_%[1]sc' || lpad(i::text, 9, '0'), 'USD', %[4]d
					FROM generate_series(%[2]d, %[3]d) AS i`, n, first, last, initialBalance),
				fmt.Sprintf(`
					UPDATE accounts SET balance = balance - %[2]d WHERE id = 'acc_%[1]sworld'`,
					n, initialBalance*int64(last-first+1)),
			})
		})
		if err != nil {
			return false, fmt.Errorf("seed customers %d-%d: %w", first, last, err)
		}
		if (first/seedBatch)%10 == 9 {
			fmt.Printf("  %d/%d customers\n", last+1, d.customers)
		}
	}

	// History. Each past payment is two transactions, so that customers have
	// statements to page through and end where they started:
	//
	//	top-up:   funding -amount, customer +amount
	//	payment:  customer -amount, merchant +(amount - fee), fee account +fee
	//
	// Merchants are picked with a cubic skew (a few merchants take most of
	// the payments), amounts skew small, and timestamps are spread over the
	// past year.
	if d.merchants > 0 {
		// SQL expression for the fee account of payment i: the same rule as
		// feeFor, applied to the payment's customer.
		feeAccount := fmt.Sprintf(`'acc_%sfee'`, n)
		if d.fees > 1 {
			feeAccount = fmt.Sprintf(`'acc_%sf' || lpad((((i * 7919) %% %d) %% %d)::text, 3, '0')`, n, d.customers, d.fees)
		}
		for first := 0; first < historyPayments; first += seedBatch {
			last := min(first+seedBatch, historyPayments) - 1
			err := store.InTx(ctx, db, func(tx pgx.Tx) error {
				return execAll(ctx, tx, []string{
					fmt.Sprintf(`
						CREATE TEMP TABLE seed_batch ON COMMIT DROP AS
						SELECT i,
						       'acc_%[1]sc' || lpad(((i * 7919) %% %[4]d)::text, 9, '0')                   AS customer,
						       'acc_%[1]sm' || lpad(floor(%[5]d * power(random(), 3))::int::text, 9, '0') AS merchant,
						       %[6]s AS fee_account,
						       amount,
						       amount * 29 / 1000 + 30                                                    AS fee,
						       now() - random() * interval '365 days'                                     AS at
						FROM (
							SELECT i, 100 + floor(random() * random() * 20000)::bigint AS amount
							FROM generate_series(%[2]d::bigint, %[3]d::bigint) AS i
						) AS s`, n, first, last, d.customers, d.merchants, feeAccount),
					fmt.Sprintf(`
						INSERT INTO transactions (id, description, created_at)
						SELECT 'txn_%[1]st' || lpad(i::text, 10, '0'), 'seed: top-up', at FROM seed_batch
						UNION ALL
						SELECT 'txn_%[1]sp' || lpad(i::text, 10, '0'), 'seed: payment', at FROM seed_batch`, n),
					fmt.Sprintf(`
						INSERT INTO entries (transaction_id, account_id, currency, amount, created_at)
						SELECT 'txn_%[1]st' || lpad(i::text, 10, '0'), 'acc_%[1]sworld', 'USD', -amount, at FROM seed_batch
						UNION ALL
						SELECT 'txn_%[1]st' || lpad(i::text, 10, '0'), customer, 'USD', amount, at FROM seed_batch
						UNION ALL
						SELECT 'txn_%[1]sp' || lpad(i::text, 10, '0'), customer, 'USD', -amount, at FROM seed_batch
						UNION ALL
						SELECT 'txn_%[1]sp' || lpad(i::text, 10, '0'), merchant, 'USD', amount - fee, at FROM seed_batch
						UNION ALL
						SELECT 'txn_%[1]sp' || lpad(i::text, 10, '0'), fee_account, 'USD', fee, at FROM seed_batch`, n),
					`
						UPDATE accounts AS a
						SET balance = a.balance + s.total
						FROM (SELECT merchant, sum(amount - fee)::bigint AS total FROM seed_batch GROUP BY merchant) AS s
						WHERE a.id = s.merchant`,
					`
						UPDATE accounts AS a
						SET balance = a.balance + s.total
						FROM (SELECT fee_account, sum(fee)::bigint AS total FROM seed_batch GROUP BY fee_account) AS s
						WHERE a.id = s.fee_account`,
					fmt.Sprintf(`
						UPDATE accounts SET balance = balance - (SELECT sum(amount)::bigint FROM seed_batch)
						WHERE id = 'acc_%[1]sworld'`, n),
				})
			})
			if err != nil {
				return false, fmt.Errorf("seed history %d-%d: %w", first, last, err)
			}
			if (first/seedBatch)%10 == 9 {
				fmt.Printf("  %d/%d historical payments\n", last+1, historyPayments)
			}
		}
	}

	// Fresh planner statistics for the tables that were just bulk-loaded.
	if _, err := db.Exec(ctx, `ANALYZE`); err != nil {
		return false, err
	}
	fmt.Printf("dataset %q: loaded in %.0fs\n", d.name, time.Since(start).Seconds())
	return false, nil
}

func execAll(ctx context.Context, tx pgx.Tx, statements []string) error {
	for _, stmt := range statements {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
