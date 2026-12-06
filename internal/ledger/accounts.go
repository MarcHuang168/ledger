package ledger

import (
	"context"
	"errors"
	"regexp"

	"github.com/jackc/pgx/v5"
)

var currencyRE = regexp.MustCompile(`^[A-Z]{3}$`)

// MaxTextLen bounds account names and transaction descriptions.
const MaxTextLen = 255

// CreateAccountParams describes a new account.
type CreateAccountParams struct {
	Name     string
	Currency string
	// AllowNegative marks accounts that may be overdrawn. Money enters the
	// system from such an account (for example a "funding" account), which is
	// why the sum of all balances is always zero.
	AllowNegative bool
}

// CreateAccount inserts an account with a zero balance.
func CreateAccount(ctx context.Context, tx pgx.Tx, p CreateAccountParams) (Account, error) {
	if !currencyRE.MatchString(p.Currency) {
		return Account{}, errf(CodeInvalid, "currency must be a 3-letter ISO 4217 code such as USD")
	}
	if len(p.Name) > MaxTextLen {
		return Account{}, errf(CodeInvalid, "name must be at most %d bytes", MaxTextLen)
	}

	a := Account{
		ID:            newID("acc"),
		Name:          p.Name,
		Currency:      p.Currency,
		AllowNegative: p.AllowNegative,
	}
	err := tx.QueryRow(ctx, `
		INSERT INTO accounts (id, name, currency, allow_negative)
		VALUES ($1, $2, $3, $4)
		RETURNING created_at`,
		a.ID, a.Name, a.Currency, a.AllowNegative,
	).Scan(&a.CreatedAt)
	if err != nil {
		return Account{}, err
	}
	a.CreatedAt = a.CreatedAt.UTC()
	return a, nil
}

// GetAccount returns one account, including its current balance.
func GetAccount(ctx context.Context, q Querier, id string) (Account, error) {
	var a Account
	err := q.QueryRow(ctx, `
		SELECT id, name, currency, allow_negative, balance, created_at
		FROM accounts
		WHERE id = $1`, id,
	).Scan(&a.ID, &a.Name, &a.Currency, &a.AllowNegative, &a.Balance, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, errf(CodeAccountNotFound, "account %q does not exist", id)
	}
	if err != nil {
		return Account{}, err
	}
	a.CreatedAt = a.CreatedAt.UTC()
	return a, nil
}

// ListEntries returns up to limit entries of one account, newest first. When
// beforeID is greater than zero, only entries with a smaller id are returned;
// this is keyset pagination, which stays fast and stable however deep the
// client pages, unlike OFFSET.
func ListEntries(ctx context.Context, q Querier, accountID string, beforeID int64, limit int) ([]Entry, error) {
	query := `
		SELECT id, transaction_id, account_id, currency, amount, created_at
		FROM entries
		WHERE account_id = $1
		ORDER BY id DESC
		LIMIT $2`
	args := []any{accountID, limit}
	if beforeID > 0 {
		query = `
		SELECT id, transaction_id, account_id, currency, amount, created_at
		FROM entries
		WHERE account_id = $1 AND id < $3
		ORDER BY id DESC
		LIMIT $2`
		args = append(args, beforeID)
	}

	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

func scanEntries(rows pgx.Rows) ([]Entry, error) {
	entries := []Entry{}
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.TransactionID, &e.AccountID, &e.Currency, &e.Amount, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.CreatedAt = e.CreatedAt.UTC()
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
