// Package testdb gives each test its own empty PostgreSQL database.
//
// Tests run against a real Postgres, not a mock: the properties under test
// (row locks, constraints, triggers, transaction isolation) only exist in the
// real database. Because the ledger tables are append-only, tests cannot clean
// up after themselves either, so every test gets a fresh database instead.
//
// Set LEDGER_TEST_DATABASE_URL to a URL with permission to create databases:
//
//	LEDGER_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
//
// Tests are skipped when it is not set.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/store"
)

// EnvVar names the environment variable holding the admin database URL.
const EnvVar = "LEDGER_TEST_DATABASE_URL"

// maxConns is the pool size of each test database. `go test ./...` runs the
// packages in parallel, and every package has its own pools, so the total
// must stay below PostgreSQL's default limit of 100 connections. With 64 per
// pool, five packages on an 18-core machine went over it and the server
// refused connections. Tests that start more goroutines than this simply
// queue for a connection; they still contend on the same rows.
const maxConns = 12

// New creates a database, applies the schema and returns a pool connected to
// it. The database is dropped when the test finishes.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	db, _ := NewWithURL(t)
	return db
}

// NewWithURL is New, and also returns the URL of the created database.
func NewWithURL(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()

	adminURL := os.Getenv(EnvVar)
	if adminURL == "" {
		t.Skipf("%s is not set; skipping test that needs PostgreSQL", EnvVar)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	admin, err := store.Open(ctx, adminURL, 2)
	if err != nil {
		t.Fatalf("connect to admin database: %v", err)
	}

	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	name := "ledger_test_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+name); err != nil {
		admin.Close()
		t.Fatalf("create database: %v", err)
	}

	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse %s: %v", EnvVar, err)
	}
	u.Path = "/" + name
	testURL := u.String()

	db, err := store.Open(ctx, testURL, maxConns)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	t.Cleanup(func() {
		db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`); err != nil {
			t.Logf("drop database %s: %v", name, err)
		}
		admin.Close()
	})
	return db, testURL
}
