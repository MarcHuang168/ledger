// Package idem makes write requests idempotent: a client that retries with the
// same Idempotency-Key gets the first response back and the operation runs
// exactly once.
//
// The whole design rests on one decision: the idempotency record and the
// ledger write are committed in the SAME database transaction.
//
//   - If the server crashes before COMMIT, both disappear. The retry finds no
//     key and runs the operation from scratch.
//   - If the server crashes after COMMIT but before the client got its
//     response, both exist. The retry finds the key and replays the stored
//     response without touching the ledger again.
//
// There is no moment where the money moved but the key is missing, or the key
// exists but the money did not move. With two separate transactions one of
// those windows would exist.
//
// Concurrent duplicates are serialised by the primary key on
// idempotency_keys: the second INSERT of the same key blocks until the first
// transaction finishes, then either replays its response (it committed) or
// claims the key itself (it rolled back).
package idem

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/store"
)

var (
	// ErrKeyReuse means the key was first used with a different request.
	// Replaying would return a response to a question the client did not ask,
	// so the request is refused instead.
	ErrKeyReuse = errors.New("idempotency key was already used with a different request")

	// ErrKeyInUse means another request with the same key is still running and
	// did not finish within the lock timeout. The client should retry.
	ErrKeyInUse = errors.New("a request with this idempotency key is still in progress")
)

// Response is what the client receives, and what is stored for replays.
type Response struct {
	Status        int
	Body          []byte
	TransactionID string // ledger transaction created by the request, if any
	Replayed      bool   // true when served from the idempotency store
}

// Store executes operations under idempotency keys.
type Store struct {
	DB *pgxpool.Pool
	// TTL is how long a key is remembered at least: it sets the key's expiry
	// time. Execute does not look at that time; the key is replayed until
	// Purge has deleted it, and only then treated as new. TTL must be longer
	// than any client's retry window.
	TTL time.Duration
	// LockTimeout bounds how long a request waits for a row lock: for a
	// duplicate of itself to finish, or for a busy account.
	LockTimeout time.Duration
}

// HashRequest fingerprints a request so a reused key with a different request
// can be detected. Each part is length-prefixed, so ("ab","c") and ("a","bc")
// hash differently.
func HashRequest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:", len(p))
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Execute runs fn at most once per key and returns its response.
//
// fn receives a database transaction nested inside the one that holds the
// idempotency record (a savepoint).
//
//   - fn returns a Response with Status < 400: the response is stored and
//     committed together with whatever fn wrote.
//   - fn returns a Response with Status >= 400 (a business refusal such as
//     insufficient funds): anything fn wrote is rolled back to the savepoint,
//     and the refusal itself is stored and committed. Retries replay it.
//   - fn returns an error: the whole transaction is rolled back, including
//     the key. Nothing happened, so a retry starts clean.
func (s *Store) Execute(ctx context.Context, key, requestHash string, fn func(tx pgx.Tx) (Response, error)) (Response, error) {
	var resp Response
	err := store.InTx(ctx, s.DB, func(tx pgx.Tx) error {
		resp = Response{}

		if _, err := tx.Exec(ctx,
			fmt.Sprintf(`SET LOCAL lock_timeout = %d`, s.LockTimeout.Milliseconds())); err != nil {
			return err
		}

		// Claim the key. If another transaction has inserted the same key and
		// not finished, this statement waits for it.
		tag, err := tx.Exec(ctx, `
			INSERT INTO idempotency_keys (key, request_hash, expires_at)
			VALUES ($1, $2, now() + ($3::bigint * interval '1 second'))
			ON CONFLICT (key) DO NOTHING`,
			key, requestHash, int64(s.TTL.Seconds()))
		if err != nil {
			if store.SQLState(err) == store.StateLockNotAvailable {
				return ErrKeyInUse
			}
			return err
		}

		if tag.RowsAffected() == 0 {
			// The key already exists and is committed: replay.
			var (
				storedHash string
				status     int
				body       string
			)
			err := tx.QueryRow(ctx, `
				SELECT request_hash, response_code, response_body
				FROM idempotency_keys
				WHERE key = $1`, key,
			).Scan(&storedHash, &status, &body)
			if errors.Is(err, pgx.ErrNoRows) {
				// Purged between the INSERT and this SELECT. Vanishingly
				// rare; the client's retry will claim the key.
				return ErrKeyInUse
			}
			if err != nil {
				return err
			}
			if storedHash != requestHash {
				return ErrKeyReuse
			}
			resp = Response{Status: status, Body: []byte(body), Replayed: true}
			return nil
		}

		// The key is ours. Run the operation inside a savepoint (pgx starts
		// one when Begin is called on a transaction).
		operation, err := tx.Begin(ctx)
		if err != nil {
			return err
		}
		r, err := fn(operation)
		if err != nil {
			return err
		}
		if r.Status >= 400 {
			// Undo the operation's writes, keep the key.
			if err := operation.Rollback(ctx); err != nil {
				return err
			}
			r.TransactionID = ""
		} else if err := operation.Commit(ctx); err != nil {
			return err
		}

		var txnID *string // nil is stored as NULL
		if r.TransactionID != "" {
			txnID = &r.TransactionID
		}
		if _, err := tx.Exec(ctx, `
			UPDATE idempotency_keys
			SET response_code = $2, response_body = $3, transaction_id = $4
			WHERE key = $1`,
			key, r.Status, string(r.Body), txnID); err != nil {
			return err
		}
		resp = r
		return nil
	})
	if err != nil {
		return Response{}, err
	}
	return resp, nil
}

// Purge deletes expired keys and returns how many were removed.
func (s *Store) Purge(ctx context.Context) (int64, error) {
	tag, err := s.DB.Exec(ctx, `DELETE FROM idempotency_keys WHERE expires_at < now()`)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
