package ledger_test

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/MarcHuang168/ledger/internal/store"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

// The tests in this file bypass the Go code and send raw SQL, the way a buggy
// future code path or a person with psql would. The database itself must
// refuse anything that breaks an invariant.

func wantSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("statement succeeded, want SQLSTATE %s", want)
	}
	if got := store.SQLState(err); got != want {
		t.Fatalf("SQLSTATE = %q (%v), want %q", got, err, want)
	}
}

func TestLedgerRowsAreAppendOnly(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	txn := mustTransfer(t, db, world, alice, 100)

	statements := map[string]string{
		"update entry amount":      `UPDATE entries SET amount = amount + 1 WHERE transaction_id = '` + txn.ID + `'`,
		"delete entries":           `DELETE FROM entries WHERE transaction_id = '` + txn.ID + `'`,
		"truncate entries":         `TRUNCATE entries`,
		"update transaction":       `UPDATE transactions SET description = 'edited' WHERE id = '` + txn.ID + `'`,
		"delete transaction":       `DELETE FROM transactions WHERE id = '` + txn.ID + `'`,
		"truncate with cascade":    `TRUNCATE transactions CASCADE`,
		"move entry to other txn":  `UPDATE entries SET transaction_id = transaction_id WHERE transaction_id = '` + txn.ID + `'`,
		"move entry to other acct": `UPDATE entries SET account_id = '` + world + `' WHERE account_id = '` + alice + `'`,
	}
	for name, stmt := range statements {
		t.Run(name, func(t *testing.T) {
			_, err := db.Exec(ctx, stmt)
			wantSQLState(t, err, store.StateAppendOnly)
		})
	}

	if got := balance(t, db, alice); got != 100 {
		t.Errorf("alice balance = %d, want 100", got)
	}
	assertReconciles(t, db)
}

func TestUnbalancedTransactionCannotCommit(t *testing.T) {
	db := testdb.New(t)
	a := newAccount(t, db, "USD", true)
	b := newAccount(t, db, "USD", true)

	cases := map[string][]string{
		"entries do not sum to zero": {
			`INSERT INTO transactions (id) VALUES ('txn_raw')`,
			`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_raw', '` + a + `', 'USD', -100)`,
			`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_raw', '` + b + `', 'USD', 90)`,
		},
		"only one entry": {
			`INSERT INTO transactions (id) VALUES ('txn_raw')`,
			`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_raw', '` + a + `', 'USD', -100)`,
		},
		"no entries at all": {
			`INSERT INTO transactions (id) VALUES ('txn_raw')`,
		},
	}
	for name, statements := range cases {
		t.Run(name, func(t *testing.T) {
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			for _, stmt := range statements {
				// Each statement is accepted: the check is deferred to COMMIT.
				if _, err := tx.Exec(ctx, stmt); err != nil {
					t.Fatalf("%s: %v", stmt, err)
				}
			}
			wantSQLState(t, tx.Commit(ctx), store.StateUnbalanced)
		})
	}

	var count int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM transactions`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Errorf("%d transactions were committed, want 0", count)
	}
}

func TestAddingAnEntryToAnExistingTransactionIsRefused(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	txn := mustTransfer(t, db, world, alice, 100)

	_, err := db.Exec(ctx,
		`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ($1, $2, 'USD', 50)`, txn.ID, alice)
	wantSQLState(t, err, store.StateUnbalanced)
}

func TestEntryCurrencyMustMatchAccount(t *testing.T) {
	db := testdb.New(t)
	usd := newAccount(t, db, "USD", true)
	eur := newAccount(t, db, "EUR", true)

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO transactions (id) VALUES ('txn_raw')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_raw', $1, 'USD', -100)`, usd); err != nil {
		t.Fatal(err)
	}
	// A USD entry on a EUR account violates the composite foreign key.
	_, err = tx.Exec(ctx,
		`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_raw', $1, 'USD', 100)`, eur)
	wantSQLState(t, err, "23503")
}

func TestBalanceCannotGoNegativeInTheDatabase(t *testing.T) {
	db := testdb.New(t)
	alice := newAccount(t, db, "USD", false)

	_, err := db.Exec(ctx, `UPDATE accounts SET balance = -1 WHERE id = $1`, alice)
	wantSQLState(t, err, store.StateCheckViolation)
}

func TestTransactionCanBeReversedOnlyOnceInTheDatabase(t *testing.T) {
	db := testdb.New(t)
	a := newAccount(t, db, "USD", true)
	b := newAccount(t, db, "USD", true)
	original := mustTransfer(t, db, a, b, 100)

	insertReversal := func(id string) error {
		return store.InTx(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx,
				`INSERT INTO transactions (id, reverses_id) VALUES ($1, $2)`, id, original.ID); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `
				INSERT INTO entries (transaction_id, account_id, currency, amount)
				VALUES ($1, $2, 'USD', 100), ($1, $3, 'USD', -100)`, id, a, b)
			return err
		})
	}
	if err := insertReversal("txn_rev_1"); err != nil {
		t.Fatalf("first raw reversal: %v", err)
	}
	wantSQLState(t, insertReversal("txn_rev_2"), store.StateUniqueViolation)
}
