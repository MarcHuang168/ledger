package store_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MarcHuang168/ledger/internal/store"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

var ctx = context.Background()

// pgError imitates a database error carrying a SQLSTATE code.
type pgError struct{ state string }

func (e *pgError) Error() string    { return "pg error " + e.state }
func (e *pgError) SQLState() string { return e.state }

// The errors pgx returns when the network between the server and PostgreSQL
// fails carry no SQLSTATE. The refused connection is a real one, made against
// a port nothing listens on.
func TestConnectionLost(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedPort := listener.Addr().String()
	listener.Close()
	_, refused := pgx.Connect(ctx, "postgres://postgres:postgres@"+closedPort+"/ledger?sslmode=disable&connect_timeout=2")
	if refused == nil {
		t.Fatal("connected to a closed port")
	}

	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()

	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"connection refused", refused, true},
		{"connection ended mid-exchange", fmt.Errorf("commit: %w", io.ErrUnexpectedEOF), true},
		{"connection already closed by the driver", fmt.Errorf("query: %w", pgconn.ErrConnClosed), true},
		{"connection reset by peer", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, true},
		{"answer from PostgreSQL", &pgError{"23505"}, false},
		{"request ran out of time", fmt.Errorf("query: %w", expired.Err()), false},
		{"request cancelled", context.Canceled, false},
		{"no error", nil, false},
		{"something else", errors.New("boom"), false},
	} {
		if got := store.ConnectionLost(tc.err); got != tc.want {
			t.Errorf("%s: ConnectionLost(%v) = %t, want %t", tc.name, tc.err, got, tc.want)
		}
	}
}

func TestMigrateIsIdempotent(t *testing.T) {
	db := testdb.New(t) // already migrated once

	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	var applied int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != 1 {
		t.Errorf("schema_migrations has %d rows, want 1", applied)
	}
}

func TestInTxCommitsOnSuccessAndRollsBackOnError(t *testing.T) {
	db := testdb.New(t)
	insert := func(id string, fail error) error {
		return store.InTx(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO accounts (id, currency) VALUES ($1, 'USD')`, id); err != nil {
				return err
			}
			return fail
		})
	}

	if err := insert("acc_kept", nil); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	if err := insert("acc_dropped", boom); !errors.Is(err, boom) {
		t.Fatalf("error = %v, want %v", err, boom)
	}

	var ids string
	if err := db.QueryRow(ctx, `SELECT string_agg(id, ',') FROM accounts`).Scan(&ids); err != nil {
		t.Fatal(err)
	}
	if ids != "acc_kept" {
		t.Errorf("accounts = %q, want only acc_kept", ids)
	}
}

func TestInTxRetriesDeadlocksAndSerializationFailures(t *testing.T) {
	db := testdb.New(t)

	for _, state := range []string{store.StateDeadlockDetected, store.StateSerializationFailure} {
		calls := 0
		err := store.InTx(ctx, db, func(tx pgx.Tx) error {
			calls++
			if calls < 3 {
				return &pgError{state: state}
			}
			return nil
		})
		if err != nil || calls != 3 {
			t.Errorf("state %s: err = %v after %d calls, want success on the 3rd call", state, err, calls)
		}
	}

	// Other errors are returned immediately.
	calls := 0
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		calls++
		return &pgError{state: store.StateUniqueViolation}
	})
	if err == nil || calls != 1 {
		t.Errorf("err = %v after %d calls, want an error after 1 call", err, calls)
	}

	// A transaction that keeps deadlocking is given up on.
	calls = 0
	err = store.InTx(ctx, db, func(tx pgx.Tx) error {
		calls++
		return &pgError{state: store.StateDeadlockDetected}
	})
	if store.SQLState(err) != store.StateDeadlockDetected || calls != 3 {
		t.Errorf("err = %v after %d calls, want a deadlock error after 3 calls", err, calls)
	}
}

func TestSQLState(t *testing.T) {
	db := testdb.New(t)

	if got := store.SQLState(errors.New("plain")); got != "" {
		t.Errorf("SQLState(plain error) = %q, want empty", got)
	}
	// A real error from the server: duplicate primary key.
	db.Exec(ctx, `INSERT INTO accounts (id, currency) VALUES ('acc_1', 'USD')`)
	_, err := db.Exec(ctx, `INSERT INTO accounts (id, currency) VALUES ('acc_1', 'USD')`)
	if got := store.SQLState(err); got != store.StateUniqueViolation {
		t.Errorf("SQLState(duplicate key) = %q, want %q", got, store.StateUniqueViolation)
	}
}

// A panic inside the transaction function must not leak the connection: with
// a pool of a few connections, a few such requests would stop the service.
func TestInTxReturnsTheConnectionWhenFnPanics(t *testing.T) {
	db := testdb.New(t)

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic did not reach the caller")
			}
		}()
		store.InTx(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `CREATE TABLE left_behind (id INT)`); err != nil {
				t.Fatal(err)
			}
			panic("boom")
		})
	}()

	if n := db.Stat().AcquiredConns(); n != 0 {
		t.Errorf("%d connections still checked out after the panic, want 0", n)
	}
	var exists bool
	if err := db.QueryRow(ctx, `SELECT to_regclass('left_behind') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Error("the transaction of the panicking function was committed")
	}
}

// After the last attempt there is nothing left to wait for. The pause used to
// be taken all the same, which showed in more than the wasted time: a request
// cancelled during it lost the database's error and reported the cancellation.
func TestInTxDoesNotPauseAfterTheLastAttempt(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attempts := 0
	err := store.InTx(ctx, db, func(tx pgx.Tx) error {
		attempts++
		if attempts == 3 {
			cancel()
		}
		return &pgError{store.StateDeadlockDetected}
	})

	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	if store.SQLState(err) != store.StateDeadlockDetected {
		t.Errorf("err = %v, want the deadlock error of the last attempt", err)
	}
}
