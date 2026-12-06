package ledger_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
)

var ctx = context.Background()

// newAccount creates an account and returns its id.
func newAccount(t testing.TB, db *pgxpool.Pool, currency string, allowNegative bool) string {
	t.Helper()
	var account ledger.Account
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		var err error
		account, err = ledger.CreateAccount(ctx, tx, ledger.CreateAccountParams{
			Currency:      currency,
			AllowNegative: allowNegative,
		})
		return err
	})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	return account.ID
}

// transfer runs one transfer in its own database transaction.
func transfer(db *pgxpool.Pool, from, to string, amount int64, currency string) (ledger.Transaction, error) {
	var txn ledger.Transaction
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		var err error
		txn, err = ledger.Transfer(ctx, tx, ledger.TransferParams{
			FromAccountID: from,
			ToAccountID:   to,
			Amount:        amount,
			Currency:      currency,
		})
		return err
	})
	return txn, err
}

func mustTransfer(t testing.TB, db *pgxpool.Pool, from, to string, amount int64) ledger.Transaction {
	t.Helper()
	txn, err := transfer(db, from, to, amount, "USD")
	if err != nil {
		t.Fatalf("transfer %d from %s to %s: %v", amount, from, to, err)
	}
	return txn
}

func reverse(db *pgxpool.Pool, txnID string) (ledger.Transaction, error) {
	var txn ledger.Transaction
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		var err error
		txn, err = ledger.Reverse(ctx, tx, txnID, "")
		return err
	})
	return txn, err
}

func balance(t testing.TB, db *pgxpool.Pool, id string) int64 {
	t.Helper()
	account, err := ledger.GetAccount(ctx, db, id)
	if err != nil {
		t.Fatalf("get account %s: %v", id, err)
	}
	return account.Balance
}

// codeOf returns the ledger error code of err, or "" for nil or other errors.
func codeOf(err error) ledger.Code {
	var e *ledger.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func wantCode(t testing.TB, err error, want ledger.Code) {
	t.Helper()
	if got := codeOf(err); got != want {
		t.Fatalf("error = %v, want code %q", err, want)
	}
}

// assertReconciles fails the test if any ledger invariant is violated.
func assertReconciles(t testing.TB, db *pgxpool.Pool) {
	t.Helper()
	report, err := recon.Run(ctx, db)
	if err != nil {
		t.Fatalf("reconciliation: %v", err)
	}
	if !report.OK {
		t.Fatalf("reconciliation found violations: %+v", report)
	}
}
