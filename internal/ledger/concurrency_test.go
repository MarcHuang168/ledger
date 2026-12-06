package ledger_test

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

// A->B and B->A at the same time is the textbook deadlock: each transaction
// holds one account and waits for the other. Ordered locking must prevent it.
func TestOpposingTransfersDoNotDeadlock(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	a := newAccount(t, db, "USD", false)
	b := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, a, 100_000)
	mustTransfer(t, db, world, b, 100_000)

	const workers, perWorker = 16, 100
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			from, to := a, b
			if w%2 == 1 {
				from, to = b, a
			}
			for i := 0; i < perWorker; i++ {
				if _, err := transfer(db, from, to, 1, "USD"); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("transfer failed: %v", err)
	}

	// Equal numbers of 1-cent transfers in each direction: balances are back
	// where they started.
	if got := balance(t, db, a); got != 100_000 {
		t.Errorf("a balance = %d, want 100000", got)
	}
	if got := balance(t, db, b); got != 100_000 {
		t.Errorf("b balance = %d, want 100000", got)
	}
	assertReconciles(t, db)
}

// 100 withdrawals of 10 race for a balance of 500. Exactly 50 may win. If the
// balance check and the write were not protected by the row lock, more than
// 50 would read "enough money" and the account would be overdrawn.
func TestConcurrentWithdrawalsNeverOverdraw(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	sink := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, alice, 500)

	const attempts = 100
	var succeeded, refused atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := transfer(db, alice, sink, 10, "USD")
			switch {
			case err == nil:
				succeeded.Add(1)
			case codeOf(err) == ledger.CodeInsufficientFunds:
				refused.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if succeeded.Load() != 50 || refused.Load() != 50 {
		t.Errorf("succeeded = %d, refused = %d, want 50 and 50", succeeded.Load(), refused.Load())
	}
	if got := balance(t, db, alice); got != 0 {
		t.Errorf("alice balance = %d, want 0", got)
	}
	if got := balance(t, db, sink); got != 500 {
		t.Errorf("sink balance = %d, want 500", got)
	}
	assertReconciles(t, db)
}

// Many workers move random amounts between a small set of accounts, so almost
// every transfer contends with another. Afterwards no money was created or
// destroyed and every invariant holds.
func TestRandomConcurrentTransfersKeepInvariants(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)

	const accounts, workers, perWorker, initial = 8, 32, 150, 1_000
	ids := make([]string, accounts)
	for i := range ids {
		ids[i] = newAccount(t, db, "USD", false)
		mustTransfer(t, db, world, ids[i], initial)
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, 42))
			for i := 0; i < perWorker; i++ {
				from := rng.IntN(accounts)
				to := (from + 1 + rng.IntN(accounts-1)) % accounts
				_, err := transfer(db, ids[from], ids[to], 1+rng.Int64N(400), "USD")
				if err != nil && codeOf(err) != ledger.CodeInsufficientFunds {
					t.Errorf("unexpected error: %v", err)
				}
			}
		}(uint64(w))
	}
	wg.Wait()

	var total int64
	for _, id := range ids {
		b := balance(t, db, id)
		if b < 0 {
			t.Errorf("account %s has negative balance %d", id, b)
		}
		total += b
	}
	if total != accounts*initial {
		t.Errorf("total balance = %d, want %d: money was created or destroyed", total, accounts*initial)
	}
	assertReconciles(t, db)
}

// Many requests try to reverse the same transaction at once. One wins.
func TestConcurrentReversalsOnlyOneWins(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	original := mustTransfer(t, db, world, alice, 700)

	const attempts = 20
	var succeeded, refused atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := reverse(db, original.ID)
			switch {
			case err == nil:
				succeeded.Add(1)
			case codeOf(err) == ledger.CodeAlreadyReversed:
				refused.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if succeeded.Load() != 1 || refused.Load() != attempts-1 {
		t.Errorf("succeeded = %d, refused = %d, want 1 and %d", succeeded.Load(), refused.Load(), attempts-1)
	}
	if got := balance(t, db, alice); got != 0 {
		t.Errorf("alice balance = %d, want 0", got)
	}
	assertReconciles(t, db)
}
