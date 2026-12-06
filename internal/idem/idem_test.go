package idem_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/idem"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

var ctx = context.Background()

func newStore(t *testing.T) *idem.Store {
	t.Helper()
	return &idem.Store{DB: testdb.New(t), TTL: time.Hour, LockTimeout: 3 * time.Second}
}

// insertAccount is the side effect used by these tests: a row whose existence
// shows whether the operation's writes were committed.
func insertAccount(tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `INSERT INTO accounts (id, currency) VALUES ($1, 'USD')`, id)
	return err
}

func accountExists(t *testing.T, db *pgxpool.Pool, id string) bool {
	t.Helper()
	var exists bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM accounts WHERE id = $1)`, id).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func keyExists(t *testing.T, db *pgxpool.Pool, key string) bool {
	t.Helper()
	var exists bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM idempotency_keys WHERE key = $1)`, key).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func TestRetryReplaysFirstResponse(t *testing.T) {
	s := newStore(t)
	calls := 0
	op := func(tx pgx.Tx) (idem.Response, error) {
		calls++
		return idem.Response{Status: 201, Body: []byte(`{"n":1}`)}, insertAccount(tx, "acc_1")
	}

	first, err := s.Execute(ctx, "key-1", "hash-a", op)
	if err != nil {
		t.Fatal(err)
	}
	if first.Replayed || first.Status != 201 {
		t.Fatalf("first response = %+v, want a fresh 201", first)
	}

	// The retry would violate the primary key on accounts if op ran again.
	second, err := s.Execute(ctx, "key-1", "hash-a", op)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || second.Status != 201 || string(second.Body) != `{"n":1}` {
		t.Fatalf("second response = %+v, want a replay of the first", second)
	}
	if calls != 1 {
		t.Errorf("operation ran %d times, want 1", calls)
	}
}

func TestSameKeyWithDifferentRequestIsRefused(t *testing.T) {
	s := newStore(t)
	op := func(tx pgx.Tx) (idem.Response, error) {
		return idem.Response{Status: 201, Body: []byte(`{}`)}, nil
	}
	if _, err := s.Execute(ctx, "key-1", "hash-a", op); err != nil {
		t.Fatal(err)
	}

	_, err := s.Execute(ctx, "key-1", "hash-b", func(tx pgx.Tx) (idem.Response, error) {
		t.Error("operation must not run for a reused key")
		return idem.Response{}, nil
	})
	if !errors.Is(err, idem.ErrKeyReuse) {
		t.Fatalf("error = %v, want ErrKeyReuse", err)
	}
}

// A business refusal is an outcome like any other: it is stored and replayed,
// and whatever the operation wrote before refusing is rolled back.
func TestRefusalIsStoredAndItsWritesAreRolledBack(t *testing.T) {
	s := newStore(t)
	calls := 0
	op := func(tx pgx.Tx) (idem.Response, error) {
		calls++
		if err := insertAccount(tx, "acc_partial"); err != nil {
			return idem.Response{}, err
		}
		return idem.Response{Status: 422, Body: []byte(`{"error":"insufficient_funds"}`), TransactionID: "txn_x"}, nil
	}

	first, err := s.Execute(ctx, "key-1", "hash-a", op)
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != 422 || first.Replayed {
		t.Fatalf("first response = %+v, want a fresh 422", first)
	}
	if accountExists(t, s.DB, "acc_partial") {
		t.Error("the refused operation's write was committed")
	}

	second, err := s.Execute(ctx, "key-1", "hash-a", op)
	if err != nil {
		t.Fatal(err)
	}
	if second.Status != 422 || !second.Replayed || string(second.Body) != string(first.Body) {
		t.Fatalf("second response = %+v, want a replay of the 422", second)
	}
	if calls != 1 {
		t.Errorf("operation ran %d times, want 1", calls)
	}
}

// An error (as opposed to a refusal) aborts everything, including the key.
// This is exactly what the database does when the server process dies before
// COMMIT, so the test also stands for "crash mid-request, then retry".
func TestErrorReleasesTheKey(t *testing.T) {
	s := newStore(t)
	boom := errors.New("connection lost")

	_, err := s.Execute(ctx, "key-1", "hash-a", func(tx pgx.Tx) (idem.Response, error) {
		if err := insertAccount(tx, "acc_1"); err != nil {
			return idem.Response{}, err
		}
		return idem.Response{}, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want %v", err, boom)
	}
	if keyExists(t, s.DB, "key-1") {
		t.Error("key survived a failed operation")
	}
	if accountExists(t, s.DB, "acc_1") {
		t.Error("write survived a failed operation")
	}

	// The retry runs the operation for real.
	resp, err := s.Execute(ctx, "key-1", "hash-a", func(tx pgx.Tx) (idem.Response, error) {
		return idem.Response{Status: 201, Body: []byte(`{}`)}, insertAccount(tx, "acc_1")
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Replayed || resp.Status != 201 {
		t.Fatalf("retry response = %+v, want a fresh 201", resp)
	}
	if !accountExists(t, s.DB, "acc_1") {
		t.Error("retry did not commit its write")
	}
}

// 50 copies of the same request arrive together. The operation runs once and
// every caller gets the same response.
func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	s := newStore(t)
	var calls atomic.Int64
	op := func(tx pgx.Tx) (idem.Response, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond) // hold the key long enough for the others to queue
		return idem.Response{Status: 201, Body: []byte(`{"id":"txn_1"}`)}, insertAccount(tx, "acc_1")
	}

	const duplicates = 50
	var fresh, replayed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < duplicates; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := s.Execute(ctx, "key-1", "hash-a", op)
			if err != nil {
				t.Errorf("execute: %v", err)
				return
			}
			if resp.Status != 201 || string(resp.Body) != `{"id":"txn_1"}` {
				t.Errorf("response = %+v, want the single stored response", resp)
			}
			if resp.Replayed {
				replayed.Add(1)
			} else {
				fresh.Add(1)
			}
		}()
	}
	wg.Wait()

	if calls.Load() != 1 {
		t.Errorf("operation ran %d times, want 1", calls.Load())
	}
	if fresh.Load() != 1 || replayed.Load() != duplicates-1 {
		t.Errorf("fresh = %d, replayed = %d, want 1 and %d", fresh.Load(), replayed.Load(), duplicates-1)
	}
}

// A duplicate that arrives while the first request is still running waits for
// it, but not forever.
func TestDuplicateGivesUpAfterLockTimeout(t *testing.T) {
	s := newStore(t)
	s.LockTimeout = 100 * time.Millisecond

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := s.Execute(ctx, "key-1", "hash-a", func(tx pgx.Tx) (idem.Response, error) {
			close(started)
			<-release
			return idem.Response{Status: 201, Body: []byte(`{}`)}, nil
		})
		done <- err
	}()
	<-started

	_, err := s.Execute(ctx, "key-1", "hash-a", func(tx pgx.Tx) (idem.Response, error) {
		t.Error("duplicate must not run while the first request holds the key")
		return idem.Response{}, nil
	})
	if !errors.Is(err, idem.ErrKeyInUse) {
		t.Fatalf("error = %v, want ErrKeyInUse", err)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first request: %v", err)
	}

	// Once the first request has committed, the duplicate is replayed.
	resp, err := s.Execute(ctx, "key-1", "hash-a", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Replayed {
		t.Errorf("response = %+v, want a replay", resp)
	}
}

func TestPurgeRemovesOnlyExpiredKeys(t *testing.T) {
	s := newStore(t)
	op := func(tx pgx.Tx) (idem.Response, error) {
		return idem.Response{Status: 201, Body: []byte(`{}`)}, nil
	}

	if _, err := s.Execute(ctx, "fresh", "hash", op); err != nil {
		t.Fatal(err)
	}
	s.TTL = -time.Hour // the next key is born expired
	if _, err := s.Execute(ctx, "expired", "hash", op); err != nil {
		t.Fatal(err)
	}

	purged, err := s.Purge(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if purged != 1 {
		t.Errorf("purged %d keys, want 1", purged)
	}
	if !keyExists(t, s.DB, "fresh") || keyExists(t, s.DB, "expired") {
		t.Error("purge removed the wrong key")
	}
}

func TestHashRequestSeparatesParts(t *testing.T) {
	if idem.HashRequest("ab", "c") == idem.HashRequest("a", "bc") {
		t.Error(`HashRequest("ab","c") == HashRequest("a","bc")`)
	}
	if idem.HashRequest("POST /transfers", `{"amount":1}`) != idem.HashRequest("POST /transfers", `{"amount":1}`) {
		t.Error("HashRequest is not deterministic")
	}
}
