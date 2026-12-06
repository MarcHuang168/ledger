package ledger

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
)

// Leg is one side of a transaction before it is written: a signed amount on
// an account.
type Leg struct {
	AccountID string
	Amount    int64
}

// MaxLegs bounds the number of entries in one transaction. The database
// re-checks the whole transaction once per entry at commit, so the cost grows
// with the square of the entry count.
const MaxLegs = 100

// PostParams describes a general transaction with 2 to MaxLegs legs.
type PostParams struct {
	Description string
	Legs        []Leg
}

// TransferParams describes moving Amount from one account to another.
type TransferParams struct {
	FromAccountID string
	ToAccountID   string
	Amount        int64 // minor units, must be positive
	Currency      string
	Description   string
}

// Transfer moves money between two accounts. It is Post with exactly two
// legs: -Amount on the source and +Amount on the destination.
func Transfer(ctx context.Context, tx pgx.Tx, p TransferParams) (Transaction, error) {
	if p.Amount <= 0 {
		return Transaction{}, errf(CodeInvalid, "amount must be a positive integer in minor units")
	}
	if p.FromAccountID == "" || p.ToAccountID == "" {
		return Transaction{}, errf(CodeInvalid, "from_account_id and to_account_id are required")
	}
	if p.FromAccountID == p.ToAccountID {
		return Transaction{}, errf(CodeInvalid, "from_account_id and to_account_id must differ")
	}
	if !currencyRE.MatchString(p.Currency) {
		return Transaction{}, errf(CodeInvalid, "currency must be a 3-letter ISO 4217 code such as USD")
	}
	legs := []Leg{
		{AccountID: p.FromAccountID, Amount: -p.Amount},
		{AccountID: p.ToAccountID, Amount: p.Amount},
	}
	return post(ctx, tx, p.Description, nil, p.Currency, legs)
}

// Post writes one balanced transaction with several legs, for example a
// payment that debits a customer and credits both a merchant and a fee
// account.
func Post(ctx context.Context, tx pgx.Tx, p PostParams) (Transaction, error) {
	return post(ctx, tx, p.Description, nil, "", p.Legs)
}

// Reverse posts a new transaction that undoes transactionID: the same
// accounts with every amount negated. The original is left untouched.
//
// A transaction can be reversed once, and a reversal cannot itself be
// reversed (to undo a reversal, post the transfer again).
func Reverse(ctx context.Context, tx pgx.Tx, transactionID, description string) (Transaction, error) {
	original, err := GetTransaction(ctx, tx, transactionID)
	if err != nil {
		return Transaction{}, err
	}
	if original.ReversesID != nil {
		return Transaction{}, errf(CodeCannotReverseReversal,
			"transaction %q is itself a reversal and cannot be reversed", transactionID)
	}

	legs := make([]Leg, len(original.Entries))
	for i, e := range original.Entries {
		legs[i] = Leg{AccountID: e.AccountID, Amount: -e.Amount}
	}
	if description == "" {
		description = "reversal of " + transactionID
	}
	return post(ctx, tx, description, &transactionID, "", legs)
}

// post is the only code path that writes transactions and entries.
//
// Concurrency: it locks every account it touches with SELECT ... FOR UPDATE,
// always in ascending id order. Two transactions that share accounts therefore
// queue behind each other instead of deadlocking (A->B and B->A both lock A
// first), and each sees the other's committed balance before deciding whether
// funds are sufficient. Row locks under READ COMMITTED are enough for this; no
// SERIALIZABLE retries are needed.
func post(ctx context.Context, tx pgx.Tx, description string, reversesID *string, currency string, legs []Leg) (Transaction, error) {
	// --- 1. Validate the shape of the request without touching the database.
	if len(description) > MaxTextLen {
		return Transaction{}, errf(CodeInvalid, "description must be at most %d bytes", MaxTextLen)
	}
	if len(legs) < 2 {
		return Transaction{}, errf(CodeInvalid, "a transaction needs at least two entries")
	}
	if len(legs) > MaxLegs {
		return Transaction{}, errf(CodeInvalid, "a transaction can have at most %d entries", MaxLegs)
	}
	var sum int64
	deltas := make(map[string]int64, len(legs)) // net change per account
	for _, leg := range legs {
		if leg.AccountID == "" {
			return Transaction{}, errf(CodeInvalid, "every entry needs an account id")
		}
		if leg.Amount == 0 {
			return Transaction{}, errf(CodeInvalid, "entry amounts must not be zero")
		}
		var ok bool
		if sum, ok = addInt64(sum, leg.Amount); !ok {
			return Transaction{}, errf(CodeInvalid, "amounts are too large")
		}
		if deltas[leg.AccountID], ok = addInt64(deltas[leg.AccountID], leg.Amount); !ok {
			return Transaction{}, errf(CodeInvalid, "amounts are too large")
		}
	}
	if sum != 0 {
		return Transaction{}, errf(CodeInvalid, "entries must sum to zero, got %d", sum)
	}
	if len(deltas) < 2 {
		return Transaction{}, errf(CodeInvalid, "a transaction must involve at least two accounts")
	}

	// --- 2. Lock the accounts, in id order.
	ids := make([]string, 0, len(deltas))
	for id := range deltas {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	accounts, err := lockAccounts(ctx, tx, ids)
	if err != nil {
		return Transaction{}, err
	}
	for _, id := range ids {
		if _, found := accounts[id]; !found {
			return Transaction{}, errf(CodeAccountNotFound, "account %q does not exist", id)
		}
	}

	// --- 3. Check the business rules against the locked, current rows.
	if currency == "" {
		currency = accounts[ids[0]].Currency
	}
	for _, id := range ids {
		if accounts[id].Currency != currency {
			return Transaction{}, errf(CodeCurrencyMismatch,
				"account %q is in %s, transaction is in %s", id, accounts[id].Currency, currency)
		}
	}

	if reversesID != nil {
		// Checked while holding the account locks: a concurrent reversal of
		// the same transaction needs the same locks, so it has either
		// committed (and is visible here) or has not started writing.
		var existing string
		err := tx.QueryRow(ctx,
			`SELECT id FROM transactions WHERE reverses_id = $1`, *reversesID,
		).Scan(&existing)
		switch {
		case err == nil:
			return Transaction{}, errf(CodeAlreadyReversed,
				"transaction %q was already reversed by %q", *reversesID, existing)
		case !errors.Is(err, pgx.ErrNoRows):
			return Transaction{}, err
		}
	}

	for _, id := range ids {
		account := accounts[id]
		newBalance, ok := addInt64(account.Balance, deltas[id])
		if !ok {
			return Transaction{}, errf(CodeInvalid, "balance of account %q would overflow", id)
		}
		if newBalance < 0 && !account.AllowNegative {
			return Transaction{}, errf(CodeInsufficientFunds,
				"account %q has balance %d, cannot take %d", id, account.Balance, -deltas[id])
		}
	}

	// --- 4. Write: transaction row, entries, balance projection.
	txn := Transaction{
		ID:          newID("txn"),
		Description: description,
		ReversesID:  reversesID,
	}
	if err := writeTransaction(ctx, tx, &txn, currency, legs, ids, deltas); err != nil {
		return Transaction{}, err
	}
	return txn, nil
}

// lockAccounts takes a row lock on every listed account and returns the rows.
// ORDER BY puts the lock step after the sort in the query plan, so the locks
// are acquired in ascending id order. COLLATE "C" pins that order to plain
// byte order regardless of the database's locale.
func lockAccounts(ctx context.Context, tx pgx.Tx, ids []string) (map[string]Account, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, name, currency, allow_negative, balance, created_at
		FROM accounts
		WHERE id = ANY($1)
		ORDER BY id COLLATE "C"
		FOR UPDATE`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	accounts := make(map[string]Account, len(ids))
	for rows.Next() {
		var a Account
		if err := rows.Scan(&a.ID, &a.Name, &a.Currency, &a.AllowNegative, &a.Balance, &a.CreatedAt); err != nil {
			return nil, err
		}
		accounts[a.ID] = a
	}
	return accounts, rows.Err()
}

// writeTransaction stores a validated transaction: the transaction row, its
// entries, and the new balances.
//
// The three statements are sent to PostgreSQL as one batch, in a single
// network round trip, instead of three. This matters because the account rows
// are locked at this point: every round trip saved here is time during which
// other transactions on the same accounts no longer have to wait.
func writeTransaction(ctx context.Context, tx pgx.Tx, txn *Transaction, currency string, legs []Leg, ids []string, deltas map[string]int64) error {
	// Arrays are how a variable number of rows is passed in one parameter;
	// unnest turns them back into rows.
	legAccounts := make([]string, len(legs))
	legAmounts := make([]int64, len(legs))
	for i, leg := range legs {
		legAccounts[i], legAmounts[i] = leg.AccountID, leg.Amount
	}
	deltaAmounts := make([]int64, len(ids))
	for i, id := range ids {
		deltaAmounts[i] = deltas[id]
	}

	batch := &pgx.Batch{}
	// A nil *string is sent as NULL.
	batch.Queue(`
		INSERT INTO transactions (id, description, reverses_id)
		VALUES ($1, $2, $3)
		RETURNING created_at`,
		txn.ID, txn.Description, txn.ReversesID)
	batch.Queue(`
		INSERT INTO entries (transaction_id, account_id, currency, amount)
		SELECT $1::text, leg.account_id, $2::text, leg.amount
		FROM unnest($3::text[], $4::bigint[]) AS leg (account_id, amount)
		RETURNING id, transaction_id, account_id, currency, amount, created_at`,
		txn.ID, currency, legAccounts, legAmounts)
	// The rows were locked by lockAccounts, so this cannot wait.
	batch.Queue(`
		UPDATE accounts AS a
		SET balance = a.balance + v.delta
		FROM unnest($1::text[], $2::bigint[]) AS v (id, delta)
		WHERE a.id = v.id`,
		ids, deltaAmounts)

	results := tx.SendBatch(ctx, batch)
	err := readWriteResults(results, txn, len(ids))
	// Close must run before the connection is used again, error or not.
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	return err
}

// readWriteResults reads the three results of writeTransaction's batch, in
// the order the statements were queued.
func readWriteResults(results pgx.BatchResults, txn *Transaction, accounts int) error {
	if err := results.QueryRow().Scan(&txn.CreatedAt); err != nil {
		return err
	}
	txn.CreatedAt = txn.CreatedAt.UTC()

	rows, err := results.Query()
	if err != nil {
		return err
	}
	txn.Entries, err = scanEntries(rows)
	rows.Close()
	if err != nil {
		return err
	}
	sort.Slice(txn.Entries, func(i, j int) bool { return txn.Entries[i].ID < txn.Entries[j].ID })

	tag, err := results.Exec()
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(accounts) {
		return fmt.Errorf("ledger: updated %d account balances, expected %d", tag.RowsAffected(), accounts)
	}
	return nil
}

// GetTransaction returns a transaction with its entries.
func GetTransaction(ctx context.Context, q Querier, id string) (Transaction, error) {
	var txn Transaction
	// reverses_id is NULL for ordinary transactions; pgx scans NULL into a
	// nil *string.
	err := q.QueryRow(ctx, `
		SELECT id, description, reverses_id, created_at
		FROM transactions
		WHERE id = $1`, id,
	).Scan(&txn.ID, &txn.Description, &txn.ReversesID, &txn.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Transaction{}, errf(CodeTransactionNotFound, "transaction %q does not exist", id)
	}
	if err != nil {
		return Transaction{}, err
	}
	txn.CreatedAt = txn.CreatedAt.UTC()

	rows, err := q.Query(ctx, `
		SELECT id, transaction_id, account_id, currency, amount, created_at
		FROM entries
		WHERE transaction_id = $1
		ORDER BY id`, id)
	if err != nil {
		return Transaction{}, err
	}
	defer rows.Close()
	if txn.Entries, err = scanEntries(rows); err != nil {
		return Transaction{}, err
	}
	return txn, nil
}

// addInt64 returns a+b and whether the addition stayed within int64.
func addInt64(a, b int64) (int64, bool) {
	c := a + b
	if (c > a) == (b > 0) {
		return c, true
	}
	return 0, false
}
