// Package store owns the PostgreSQL connection pool, schema migrations and the
// transaction helper used by the rest of the service.
//
// The service talks to Postgres through pgx's native interface and its
// connection pool (pgxpool), not through database/sql: the ledger only ever
// runs on PostgreSQL, and the native interface understands PostgreSQL types
// such as arrays directly.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/migrations"
)

// PostgreSQL error codes (SQLSTATE) the service reacts to.
const (
	StateSerializationFailure = "40001"
	StateDeadlockDetected     = "40P01"
	StateLockNotAvailable     = "55P03" // lock_timeout expired
	StateUniqueViolation      = "23505"
	StateCheckViolation       = "23514"
	StateInvalidText          = "22021" // a text value with a NUL byte or invalid UTF-8
	StateAppendOnly           = "LG001" // raised by ledger_forbid_mutation()
	StateUnbalanced           = "LG002" // raised by ledger_check_balanced()
)

// Open creates a connection pool and waits until the database answers, so the
// server can be started at the same time as its database (docker compose).
func Open(ctx context.Context, url string, maxConns int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	config.MaxConns = int32(maxConns)

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = pool.Ping(pingCtx)
		cancel()
		if err == nil {
			return pool, nil
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			pool.Close()
			return nil, fmt.Errorf("database not reachable: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// migrationLockID is an arbitrary constant for pg_advisory_lock. It stops two
// server processes that start together from applying the schema twice.
const migrationLockID = 727_001

// Migrate applies every embedded *.sql file that has not been applied yet, in
// file-name order. Each file runs in its own transaction.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	// One dedicated connection: the advisory lock belongs to the session.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockID); err != nil {
		return fmt.Errorf("take migration lock: %w", err)
	}
	defer conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, migrationLockID)

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT        PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	names, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)

	for _, name := range names {
		var applied bool
		if err := conn.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name,
		).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}

		body, err := migrations.FS.ReadFile(name)
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		// No arguments: pgx sends the file with the simple query protocol,
		// which accepts several statements in one string.
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("apply %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit %s: %w", name, err)
		}
	}
	return nil
}

// SQLState returns the PostgreSQL error code carried by err, or "" if err did
// not come from the database server. pgx reports server errors as
// *pgconn.PgError, which has this method.
func SQLState(err error) string {
	var pgErr interface{ SQLState() string }
	if errors.As(err, &pgErr) {
		return pgErr.SQLState()
	}
	return ""
}

// ConnectionLost reports whether err means the database could not be reached
// or the connection to it broke: the network's failure, not an answer from
// PostgreSQL, so there is no SQLSTATE to look at. It covers a refused or
// failed connection attempt, a connection that ended in the middle of an
// exchange, and one the driver had already given up on.
//
// A context that ran out is not a lost connection, even though pgx closes the
// connection when that happens.
func ConnectionLost(err error) bool {
	if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error // connection reset, broken pipe
	return errors.As(err, &connectErr) ||
		errors.As(err, &netErr) ||
		errors.Is(err, pgconn.ErrConnClosed) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.EOF)
}

// IsRetryable reports whether the database aborted the transaction in a way
// that guarantees nothing was committed and running it again is safe.
//
// Connection errors are deliberately not retryable here: if the connection
// drops while COMMIT is in flight the outcome is unknown, and only the client,
// holding its idempotency key, can retry safely.
func IsRetryable(err error) bool {
	switch SQLState(err) {
	case StateSerializationFailure, StateDeadlockDetected:
		return true
	}
	return false
}

const maxTxAttempts = 3

// InTx runs fn inside a READ COMMITTED transaction and commits if fn returns
// nil. Any error rolls the transaction back. If the database reports a
// deadlock or serialization failure, the whole of fn is run again in a fresh
// transaction, so fn must not have side effects outside the database.
func InTx(ctx context.Context, pool *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	var err error
	for attempt := 1; attempt <= maxTxAttempts; attempt++ {
		err = runTx(ctx, pool, fn)
		// The pause below is for the attempt that follows it; after the last
		// attempt there is none.
		if err == nil || !IsRetryable(err) || attempt == maxTxAttempts {
			return err
		}
		backoff := time.Duration(attempt) * (5*time.Millisecond + rand.N(10*time.Millisecond))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}
	return err
}

func runTx(ctx context.Context, pool *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	// Deferred so that it also runs when fn panics: the connection goes back
	// to the pool only when the transaction ends. After a successful commit
	// this is a no-op. It ignores the request's cancellation, so a cancelled
	// request still returns its connection clean.
	defer tx.Rollback(context.WithoutCancel(ctx))

	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
