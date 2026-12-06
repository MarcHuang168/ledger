package ledger_test

import (
	"math"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/store"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

func TestTransferMovesMoney(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	bob := newAccount(t, db, "USD", false)

	mustTransfer(t, db, world, alice, 1000)
	txn := mustTransfer(t, db, alice, bob, 300)

	if got := balance(t, db, alice); got != 700 {
		t.Errorf("alice balance = %d, want 700", got)
	}
	if got := balance(t, db, bob); got != 300 {
		t.Errorf("bob balance = %d, want 300", got)
	}
	if got := balance(t, db, world); got != -1000 {
		t.Errorf("world balance = %d, want -1000", got)
	}

	if len(txn.Entries) != 2 {
		t.Fatalf("transaction has %d entries, want 2", len(txn.Entries))
	}
	if sum := txn.Entries[0].Amount + txn.Entries[1].Amount; sum != 0 {
		t.Errorf("entries sum to %d, want 0", sum)
	}

	stored, err := ledger.GetTransaction(ctx, db, txn.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Entries) != 2 || stored.Entries[0] != txn.Entries[0] || stored.Entries[1] != txn.Entries[1] {
		t.Errorf("stored entries %+v differ from returned entries %+v", stored.Entries, txn.Entries)
	}
	assertReconciles(t, db)
}

func TestTransferRefusals(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	bob := newAccount(t, db, "USD", false)
	euro := newAccount(t, db, "EUR", false)
	mustTransfer(t, db, world, alice, 100)

	cases := []struct {
		name     string
		from, to string
		amount   int64
		currency string
		want     ledger.Code
	}{
		{"insufficient funds", alice, bob, 101, "USD", ledger.CodeInsufficientFunds},
		{"empty source account", bob, alice, 1, "USD", ledger.CodeInsufficientFunds},
		{"zero amount", alice, bob, 0, "USD", ledger.CodeInvalid},
		{"negative amount", alice, bob, -5, "USD", ledger.CodeInvalid},
		{"same account", alice, alice, 5, "USD", ledger.CodeInvalid},
		{"bad currency code", alice, bob, 5, "usd", ledger.CodeInvalid},
		{"unknown source", "acc_missing", bob, 5, "USD", ledger.CodeAccountNotFound},
		{"unknown destination", alice, "acc_missing", 5, "USD", ledger.CodeAccountNotFound},
		{"request currency differs from accounts", alice, bob, 5, "EUR", ledger.CodeCurrencyMismatch},
		{"accounts in different currencies", alice, euro, 5, "USD", ledger.CodeCurrencyMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := transfer(db, tc.from, tc.to, tc.amount, tc.currency)
			wantCode(t, err, tc.want)
		})
	}

	// None of the refused transfers may have left a trace.
	if got := balance(t, db, alice); got != 100 {
		t.Errorf("alice balance = %d, want 100", got)
	}
	if got := balance(t, db, bob); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}
	assertReconciles(t, db)
}

func TestTransferCanSpendExactBalance(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	bob := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, alice, 100)

	mustTransfer(t, db, alice, bob, 100)
	if got := balance(t, db, alice); got != 0 {
		t.Errorf("alice balance = %d, want 0", got)
	}
}

func TestReverse(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	bob := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, alice, 1000)
	original := mustTransfer(t, db, alice, bob, 400)

	reversal, err := reverse(db, original.ID)
	if err != nil {
		t.Fatalf("reverse: %v", err)
	}
	if reversal.ReversesID == nil || *reversal.ReversesID != original.ID {
		t.Errorf("reversal.ReversesID = %v, want %s", reversal.ReversesID, original.ID)
	}
	if got := balance(t, db, alice); got != 1000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, db, bob); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}

	// The reversal mirrors the original entry by entry.
	for i, e := range reversal.Entries {
		o := original.Entries[i]
		if e.AccountID != o.AccountID || e.Amount != -o.Amount {
			t.Errorf("reversal entry %d = %+v, want the negation of %+v", i, e, o)
		}
	}

	// The original is untouched.
	stored, err := ledger.GetTransaction(ctx, db, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Entries) != 2 || stored.Entries[0] != original.Entries[0] || stored.Entries[1] != original.Entries[1] {
		t.Errorf("original transaction changed: %+v", stored)
	}

	t.Run("a transaction is reversed at most once", func(t *testing.T) {
		_, err := reverse(db, original.ID)
		wantCode(t, err, ledger.CodeAlreadyReversed)
	})
	t.Run("a reversal cannot be reversed", func(t *testing.T) {
		_, err := reverse(db, reversal.ID)
		wantCode(t, err, ledger.CodeCannotReverseReversal)
	})
	t.Run("unknown transaction", func(t *testing.T) {
		_, err := reverse(db, "txn_missing")
		wantCode(t, err, ledger.CodeTransactionNotFound)
	})
	assertReconciles(t, db)
}

func TestReverseRefusedWhenMoneyWasSpent(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	bob := newAccount(t, db, "USD", false)
	carol := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, alice, 500)
	original := mustTransfer(t, db, alice, bob, 500)
	mustTransfer(t, db, bob, carol, 200) // bob now holds only 300

	_, err := reverse(db, original.ID)
	wantCode(t, err, ledger.CodeInsufficientFunds)

	if got := balance(t, db, bob); got != 300 {
		t.Errorf("bob balance = %d, want 300", got)
	}
	assertReconciles(t, db)
}

func TestPostMultiLeg(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	held := newAccount(t, db, "USD", false)
	revenue := newAccount(t, db, "USD", false)
	available := newAccount(t, db, "USD", false)
	mustTransfer(t, db, world, held, 100)

	post := func(legs ...ledger.Leg) error {
		return store.InTx(ctx, db, func(tx pgx.Tx) error {
			_, err := ledger.Post(ctx, tx, ledger.PostParams{Description: "settle", Legs: legs})
			return err
		})
	}

	// One debit split across two credits, in a single transaction.
	if err := post(
		ledger.Leg{AccountID: held, Amount: -100},
		ledger.Leg{AccountID: revenue, Amount: 70},
		ledger.Leg{AccountID: available, Amount: 30},
	); err != nil {
		t.Fatalf("post: %v", err)
	}
	if h, r, a := balance(t, db, held), balance(t, db, revenue), balance(t, db, available); h != 0 || r != 70 || a != 30 {
		t.Errorf("balances held=%d revenue=%d available=%d, want 0/70/30", h, r, a)
	}

	t.Run("legs that do not sum to zero", func(t *testing.T) {
		wantCode(t, post(ledger.Leg{AccountID: revenue, Amount: -70}, ledger.Leg{AccountID: available, Amount: 60}), ledger.CodeInvalid)
	})
	t.Run("a single leg", func(t *testing.T) {
		wantCode(t, post(ledger.Leg{AccountID: revenue, Amount: -70}), ledger.CodeInvalid)
	})
	t.Run("a zero leg", func(t *testing.T) {
		wantCode(t, post(ledger.Leg{AccountID: revenue, Amount: 0}, ledger.Leg{AccountID: available, Amount: 0}), ledger.CodeInvalid)
	})
	t.Run("both legs on one account", func(t *testing.T) {
		wantCode(t, post(ledger.Leg{AccountID: revenue, Amount: -5}, ledger.Leg{AccountID: revenue, Amount: 5}), ledger.CodeInvalid)
	})
	t.Run("too many legs", func(t *testing.T) {
		legs := make([]ledger.Leg, ledger.MaxLegs+2)
		for i := range legs {
			legs[i] = ledger.Leg{AccountID: revenue, Amount: 1}
			if i%2 == 1 {
				legs[i] = ledger.Leg{AccountID: available, Amount: -1}
			}
		}
		wantCode(t, post(legs...), ledger.CodeInvalid)
	})
	t.Run("amounts that overflow int64", func(t *testing.T) {
		wantCode(t, post(
			ledger.Leg{AccountID: world, Amount: math.MinInt64},
			ledger.Leg{AccountID: revenue, Amount: math.MaxInt64},
			ledger.Leg{AccountID: available, Amount: 1},
			ledger.Leg{AccountID: world, Amount: -1},
			ledger.Leg{AccountID: available, Amount: 1},
		), ledger.CodeInvalid)
	})
	assertReconciles(t, db)
}

func TestBalanceOverflowIsRefused(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)

	if _, err := transfer(db, world, alice, math.MaxInt64, "USD"); err != nil {
		t.Fatalf("first transfer: %v", err)
	}
	_, err := transfer(db, world, alice, 1, "USD")
	wantCode(t, err, ledger.CodeInvalid)
	assertReconciles(t, db)
}

func TestListEntriesPagination(t *testing.T) {
	db := testdb.New(t)
	world := newAccount(t, db, "USD", true)
	alice := newAccount(t, db, "USD", false)
	for amount := int64(1); amount <= 5; amount++ {
		mustTransfer(t, db, world, alice, amount)
	}

	// Newest first: amounts 5, 4, 3, 2, 1.
	page1, err := ledger.ListEntries(ctx, db, alice, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page1) != 2 || page1[0].Amount != 5 || page1[1].Amount != 4 {
		t.Fatalf("page 1 = %+v, want amounts 5 then 4", page1)
	}
	page2, err := ledger.ListEntries(ctx, db, alice, page1[1].ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(page2) != 3 || page2[0].Amount != 3 || page2[2].Amount != 1 {
		t.Fatalf("page 2 = %+v, want amounts 3, 2, 1", page2)
	}
}
