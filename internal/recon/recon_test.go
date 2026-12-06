package recon_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

var ctx = context.Background()

// seed creates a funding account and a customer account with one transfer
// between them, and returns their ids.
func seed(t *testing.T, db *pgxpool.Pool) (world, alice string) {
	t.Helper()
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		w, err := ledger.CreateAccount(ctx, tx, ledger.CreateAccountParams{Currency: "USD", AllowNegative: true})
		if err != nil {
			return err
		}
		a, err := ledger.CreateAccount(ctx, tx, ledger.CreateAccountParams{Currency: "USD"})
		if err != nil {
			return err
		}
		world, alice = w.ID, a.ID
		_, err = ledger.Transfer(ctx, tx, ledger.TransferParams{
			FromAccountID: world, ToAccountID: alice, Amount: 500, Currency: "USD",
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return world, alice
}

func run(t *testing.T, db *pgxpool.Pool) recon.Report {
	t.Helper()
	report, err := recon.Run(ctx, db)
	if err != nil {
		t.Fatalf("recon.Run: %v", err)
	}
	return report
}

func TestConsistentLedgerReconciles(t *testing.T) {
	db := testdb.New(t)
	seed(t, db)

	report := run(t, db)
	if !report.OK || report.Violations() != 0 {
		t.Fatalf("report = %+v, want OK", report)
	}
	if report.Accounts != 2 || report.Transactions != 1 || report.Entries != 2 {
		t.Errorf("counts = %d accounts, %d transactions, %d entries; want 2, 1, 2",
			report.Accounts, report.Transactions, report.Entries)
	}
}

func TestEmptyLedgerReconciles(t *testing.T) {
	db := testdb.New(t)
	if report := run(t, db); !report.OK {
		t.Fatalf("report = %+v, want OK", report)
	}
}

// The remaining tests corrupt the data on purpose and check that
// reconciliation notices. Some corruptions are impossible through normal SQL
// because the schema forbids them, so the tests first switch the protection
// off, the way only a superuser could.

func TestDetectsBalanceDrift(t *testing.T) {
	db := testdb.New(t)
	_, alice := seed(t, db)

	// The balance projection is edited without a matching entry.
	if _, err := db.Exec(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = $1`, alice); err != nil {
		t.Fatal(err)
	}

	report := run(t, db)
	if report.OK {
		t.Fatal("report is OK, want balance drift")
	}
	if len(report.BalanceDrift) != 1 {
		t.Fatalf("balance drift = %+v, want one account", report.BalanceDrift)
	}
	if d := report.BalanceDrift[0]; d.AccountID != alice || d.Balance != 501 || d.EntrySum != 500 {
		t.Errorf("drift = %+v, want account %s with balance 501 and entry sum 500", d, alice)
	}
}

func TestDetectsUnbalancedTransaction(t *testing.T) {
	db := testdb.New(t)
	_, alice := seed(t, db)

	// session_replication_role = replica disables triggers for this session,
	// which lets a one-sided transaction through.
	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, stmt := range []string{
		`SET session_replication_role = replica`,
		`INSERT INTO transactions (id) VALUES ('txn_one_sided')`,
		`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES ('txn_one_sided', '` + alice + `', 'USD', 25)`,
		`UPDATE accounts SET balance = balance + 25 WHERE id = '` + alice + `'`,
		`SET session_replication_role = DEFAULT`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	report := run(t, db)
	if report.OK {
		t.Fatal("report is OK, want violations")
	}
	if len(report.UnbalancedTransactions) != 1 || report.UnbalancedTransactions[0] != "txn_one_sided" {
		t.Errorf("unbalanced transactions = %v, want [txn_one_sided]", report.UnbalancedTransactions)
	}
	if len(report.NonZeroCurrencies) != 1 || report.NonZeroCurrencies[0] != (recon.CurrencyTotal{Currency: "USD", Sum: 25}) {
		t.Errorf("non-zero currencies = %+v, want USD off by 25", report.NonZeroCurrencies)
	}
	// The balance was updated to match, so check 3 alone would have missed this.
	if len(report.BalanceDrift) != 0 {
		t.Errorf("balance drift = %+v, want none", report.BalanceDrift)
	}
}

func TestDetectsTransactionWithoutEntries(t *testing.T) {
	db := testdb.New(t)
	seed(t, db)

	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, stmt := range []string{
		`SET session_replication_role = replica`,
		`INSERT INTO transactions (id) VALUES ('txn_empty')`,
		`SET session_replication_role = DEFAULT`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	report := run(t, db)
	if len(report.UnbalancedTransactions) != 1 || report.UnbalancedTransactions[0] != "txn_empty" {
		t.Errorf("unbalanced transactions = %v, want [txn_empty]", report.UnbalancedTransactions)
	}
}

func TestDetectsForbiddenNegativeBalance(t *testing.T) {
	db := testdb.New(t)
	world, alice := seed(t, db)

	// Drop the CHECK constraint, then overdraw alice with a balanced transfer.
	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, stmt := range []string{
		`ALTER TABLE accounts DROP CONSTRAINT accounts_balance_non_negative`,
		`BEGIN`,
		`INSERT INTO transactions (id) VALUES ('txn_overdraw')`,
		`INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES
			('txn_overdraw', '` + alice + `', 'USD', -900), ('txn_overdraw', '` + world + `', 'USD', 900)`,
		`UPDATE accounts SET balance = balance - 900 WHERE id = '` + alice + `'`,
		`UPDATE accounts SET balance = balance + 900 WHERE id = '` + world + `'`,
		`COMMIT`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	report := run(t, db)
	if len(report.NegativeBalances) != 1 || report.NegativeBalances[0] != alice {
		t.Errorf("negative balances = %v, want [%s]", report.NegativeBalances, alice)
	}
	// Everything else about this transaction is consistent.
	if len(report.UnbalancedTransactions)+len(report.BalanceDrift)+len(report.NonZeroCurrencies) != 0 {
		t.Errorf("report = %+v, want only the negative balance", report)
	}
}
