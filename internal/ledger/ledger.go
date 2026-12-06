// Package ledger implements the double-entry bookkeeping core: accounts,
// balanced transactions, and reversals.
//
// Four invariants hold at every commit:
//
//  1. Every transaction has at least two entries and they sum to zero.
//  2. Transactions and entries are append-only. A mistake is corrected by a
//     reversal transaction, and a transaction can be reversed at most once.
//  3. An account's balance equals the sum of its entries.
//  4. An account with allow_negative = false never has a negative balance.
//
// This package checks 1, 2 and 4 before it writes, and keeps 3 true by
// updating the balance in the same database transaction as the entries. The
// schema (migrations/0001_init.sql) enforces 1, 2 and 4 independently, and
// internal/recon verifies all four after the fact.
//
// Every function that writes takes a pgx.Tx: the caller owns the database
// transaction, which is what lets the idempotency record and the ledger write
// commit atomically.
package ledger

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Account is a holder of value in a single currency.
type Account struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Currency      string    `json:"currency"`
	AllowNegative bool      `json:"allow_negative"`
	Balance       int64     `json:"balance"`
	CreatedAt     time.Time `json:"created_at"`
}

// Entry is one signed movement on one account. Amount is in minor units
// (cents): positive adds to the account, negative takes from it.
type Entry struct {
	ID            int64     `json:"id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	Currency      string    `json:"currency"`
	Amount        int64     `json:"amount"`
	CreatedAt     time.Time `json:"created_at"`
}

// Transaction groups entries that must be applied together and sum to zero.
type Transaction struct {
	ID          string    `json:"id"`
	Description string    `json:"description"`
	ReversesID  *string   `json:"reverses_id,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	Entries     []Entry   `json:"entries"`
}

// Code identifies a business-rule failure. The API maps codes to HTTP statuses.
type Code string

const (
	CodeInvalid               Code = "invalid_request"
	CodeAccountNotFound       Code = "account_not_found"
	CodeTransactionNotFound   Code = "transaction_not_found"
	CodeInsufficientFunds     Code = "insufficient_funds"
	CodeCurrencyMismatch      Code = "currency_mismatch"
	CodeAlreadyReversed       Code = "already_reversed"
	CodeCannotReverseReversal Code = "cannot_reverse_reversal"
)

// Error is a business-rule failure: the request was understood and refused.
// It is a deterministic outcome, so the idempotency layer stores it and
// replays it like a success. Any other error type means something went wrong
// (database down, bug) and nothing is stored.
type Error struct {
	Code    Code
	Message string
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

func errf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Querier is satisfied by both *pgxpool.Pool and pgx.Tx, so reads can run
// with or without an explicit transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// newID returns a random identifier such as "txn_3f9a1c0e5b7d2a4c6e8f0a1b".
// 96 random bits make collisions practically impossible, and unlike a serial
// number the ID reveals nothing about volume.
func newID(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("ledger: crypto/rand failed: " + err.Error())
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}
