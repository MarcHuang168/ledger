// Package recon re-derives the ledger's invariants from the stored rows.
//
// The write path and the schema are built so these checks can never fail.
// Reconciliation is the independent proof: it does not trust the write path,
// it reads the tables and recomputes everything. The chaos tool runs it after
// every fault-injection run, and the server runs it on a timer.
package recon

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// maxListed caps how many offending rows a report names; the counts of what
// was scanned are always complete.
const maxListed = 100

// CurrencyTotal is a currency whose entries do not sum to zero.
type CurrencyTotal struct {
	Currency string `json:"currency"`
	Sum      int64  `json:"sum"`
}

// Drift is an account whose stored balance differs from the sum of its entries.
type Drift struct {
	AccountID string `json:"account_id"`
	Balance   int64  `json:"balance"`
	EntrySum  int64  `json:"entry_sum"`
}

// Report is the result of one reconciliation run. The four slices are empty
// when the ledger is consistent.
type Report struct {
	CheckedAt    time.Time `json:"checked_at"`
	Accounts     int64     `json:"accounts"`
	Transactions int64     `json:"transactions"`
	Entries      int64     `json:"entries"`

	// Check 1: all entries of a currency sum to zero across the whole ledger.
	NonZeroCurrencies []CurrencyTotal `json:"non_zero_currencies"`
	// Check 2: every transaction has >= 2 entries that sum to zero.
	UnbalancedTransactions []string `json:"unbalanced_transactions"`
	// Check 3: every account's balance equals the sum of its entries.
	BalanceDrift []Drift `json:"balance_drift"`
	// Check 4: no account that forbids it has a negative balance.
	NegativeBalances []string `json:"negative_balances"`

	OK bool `json:"ok"`
}

// Violations is the number of offending rows listed in the report.
func (r Report) Violations() int {
	return len(r.NonZeroCurrencies) + len(r.UnbalancedTransactions) + len(r.BalanceDrift) + len(r.NegativeBalances)
}

// Run executes all checks against one consistent snapshot of the database.
//
// REPEATABLE READ gives every query in the run the same snapshot, so the
// checks agree with each other even while transfers are committing. READ ONLY
// documents, and enforces, that reconciliation never changes data.
func Run(ctx context.Context, pool *pgxpool.Pool) (Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Report{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	report := Report{
		CheckedAt:              time.Now().UTC(),
		NonZeroCurrencies:      []CurrencyTotal{},
		UnbalancedTransactions: []string{},
		BalanceDrift:           []Drift{},
		NegativeBalances:       []string{},
	}

	if err := tx.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM accounts),
		       (SELECT count(*) FROM transactions),
		       (SELECT count(*) FROM entries)`,
	).Scan(&report.Accounts, &report.Transactions, &report.Entries); err != nil {
		return Report{}, err
	}

	// Check 1.
	rows, err := tx.Query(ctx, `
		SELECT currency, sum(amount)::bigint
		FROM entries
		GROUP BY currency
		HAVING sum(amount) <> 0
		ORDER BY currency`)
	if err != nil {
		return Report{}, err
	}
	for rows.Next() {
		var c CurrencyTotal
		if err := rows.Scan(&c.Currency, &c.Sum); err != nil {
			rows.Close()
			return Report{}, err
		}
		report.NonZeroCurrencies = append(report.NonZeroCurrencies, c)
	}
	if err := closeRows(rows); err != nil {
		return Report{}, err
	}

	// Check 2.
	rows, err = tx.Query(ctx, `
		SELECT DISTINCT transaction_id FROM (
			SELECT transaction_id
			FROM entries
			GROUP BY transaction_id, currency
			HAVING sum(amount) <> 0
			UNION ALL
			SELECT t.id
			FROM transactions t
			LEFT JOIN entries e ON e.transaction_id = t.id
			GROUP BY t.id
			HAVING count(e.id) < 2
		) AS bad
		ORDER BY transaction_id
		LIMIT $1`, maxListed)
	if err != nil {
		return Report{}, err
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return Report{}, err
		}
		report.UnbalancedTransactions = append(report.UnbalancedTransactions, id)
	}
	if err := closeRows(rows); err != nil {
		return Report{}, err
	}

	// Check 3.
	rows, err = tx.Query(ctx, `
		SELECT a.id, a.balance, coalesce(s.total, 0)
		FROM accounts a
		LEFT JOIN (
			SELECT account_id, sum(amount)::bigint AS total
			FROM entries
			GROUP BY account_id
		) s ON s.account_id = a.id
		WHERE a.balance <> coalesce(s.total, 0)
		ORDER BY a.id
		LIMIT $1`, maxListed)
	if err != nil {
		return Report{}, err
	}
	for rows.Next() {
		var d Drift
		if err := rows.Scan(&d.AccountID, &d.Balance, &d.EntrySum); err != nil {
			rows.Close()
			return Report{}, err
		}
		report.BalanceDrift = append(report.BalanceDrift, d)
	}
	if err := closeRows(rows); err != nil {
		return Report{}, err
	}

	// Check 4.
	rows, err = tx.Query(ctx, `
		SELECT id
		FROM accounts
		WHERE balance < 0 AND NOT allow_negative
		ORDER BY id
		LIMIT $1`, maxListed)
	if err != nil {
		return Report{}, err
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return Report{}, err
		}
		report.NegativeBalances = append(report.NegativeBalances, id)
	}
	if err := closeRows(rows); err != nil {
		return Report{}, err
	}

	report.OK = report.Violations() == 0
	return report, nil
}

// closeRows releases the result set and returns any error met while reading it.
func closeRows(rows pgx.Rows) error {
	rows.Close()
	return rows.Err()
}
