package ledger_test

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

// Model-based property test.
//
// A random sequence of operations is applied both to the real ledger and to a
// tiny in-memory model (plain maps and integers, obviously correct). After
// every step the two must agree: the same outcome (success or the same
// refusal) and the same balance on every account. Reconciliation is run along
// the way. The sequence is derived from a seed, so a failure is reproducible.

type modelAccount struct {
	id            string
	currency      string
	allowNegative bool
	balance       int64
}

type modelTxn struct {
	id         string
	deltas     map[string]int64 // account id -> signed amount
	reversed   bool
	isReversal bool
}

type model struct {
	accounts []*modelAccount
	byID     map[string]*modelAccount
	txns     []*modelTxn
}

// canApply reports whether applying deltas would overdraw an account.
func (m *model) canApply(deltas map[string]int64) bool {
	for id, delta := range deltas {
		a := m.byID[id]
		if a.balance+delta < 0 && !a.allowNegative {
			return false
		}
	}
	return true
}

func (m *model) apply(deltas map[string]int64) {
	for id, delta := range deltas {
		m.byID[id].balance += delta
	}
}

func TestLedgerMatchesModel(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			runModelTest(t, seed, 250)
		})
	}
}

func runModelTest(t *testing.T, seed uint64, steps int) {
	db := testdb.New(t)
	rng := rand.New(rand.NewPCG(seed, seed))
	m := &model{byID: map[string]*modelAccount{}}

	addAccount := func(currency string, allowNegative bool) {
		id := newAccount(t, db, currency, allowNegative)
		a := &modelAccount{id: id, currency: currency, allowNegative: allowNegative}
		m.accounts = append(m.accounts, a)
		m.byID[id] = a
	}
	// Start with a funding account per currency and two ordinary accounts.
	addAccount("USD", true)
	addAccount("EUR", true)
	addAccount("USD", false)
	addAccount("USD", false)

	for step := 0; step < steps; step++ {
		var op string
		switch roll := rng.IntN(100); {
		case roll < 6 && len(m.accounts) < 10:
			currency := "USD"
			if rng.IntN(4) == 0 {
				currency = "EUR"
			}
			addAccount(currency, rng.IntN(5) == 0)
			op = "create account"

		case roll < 75 || len(m.txns) == 0:
			from := m.accounts[rng.IntN(len(m.accounts))]
			to := m.accounts[rng.IntN(len(m.accounts))]
			for to == from {
				to = m.accounts[rng.IntN(len(m.accounts))]
			}
			currency := from.currency
			if rng.IntN(10) == 0 {
				currency = "EUR"
			}
			amount := 1 + rng.Int64N(300)
			op = fmt.Sprintf("transfer %d %s from %s to %s", amount, currency, from.id, to.id)

			deltas := map[string]int64{from.id: -amount, to.id: amount}
			var want ledger.Code
			switch {
			case from.currency != currency || to.currency != currency:
				want = ledger.CodeCurrencyMismatch
			case !m.canApply(deltas):
				want = ledger.CodeInsufficientFunds
			}

			txn, err := transfer(db, from.id, to.id, amount, currency)
			if got := codeOf(err); got != want || (err != nil && got == "") {
				t.Fatalf("step %d: %s: got error %v, model expects code %q", step, op, err, want)
			}
			if err == nil {
				m.apply(deltas)
				m.txns = append(m.txns, &modelTxn{id: txn.ID, deltas: deltas})
			}

		default:
			target := m.txns[rng.IntN(len(m.txns))]
			op = "reverse " + target.id

			deltas := map[string]int64{}
			for id, delta := range target.deltas {
				deltas[id] = -delta
			}
			var want ledger.Code
			switch {
			case target.isReversal:
				want = ledger.CodeCannotReverseReversal
			case target.reversed:
				want = ledger.CodeAlreadyReversed
			case !m.canApply(deltas):
				want = ledger.CodeInsufficientFunds
			}

			txn, err := reverse(db, target.id)
			if got := codeOf(err); got != want || (err != nil && got == "") {
				t.Fatalf("step %d: %s: got error %v, model expects code %q", step, op, err, want)
			}
			if err == nil {
				m.apply(deltas)
				target.reversed = true
				m.txns = append(m.txns, &modelTxn{id: txn.ID, deltas: deltas, isReversal: true})
			}
		}

		compareBalances(t, db, m, step, op)
		if step%25 == 0 {
			assertReconciles(t, db)
		}
	}
	assertReconciles(t, db)
}

func compareBalances(t *testing.T, db *pgxpool.Pool, m *model, step int, op string) {
	t.Helper()
	rows, err := db.Query(ctx, `SELECT id, balance FROM accounts`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	seen := 0
	for rows.Next() {
		var (
			id  string
			got int64
		)
		if err := rows.Scan(&id, &got); err != nil {
			t.Fatal(err)
		}
		seen++
		if want := m.byID[id].balance; got != want {
			t.Fatalf("step %d: after %q: account %s balance = %d, model says %d", step, op, id, got, want)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if seen != len(m.accounts) {
		t.Fatalf("step %d: database has %d accounts, model has %d", step, seen, len(m.accounts))
	}
}
