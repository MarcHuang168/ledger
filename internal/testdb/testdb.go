// Package testdb gives each test its own empty PostgreSQL database.
//
// Tests run against a real Postgres, not a mock: the properties under test
// (row locks, constraints, triggers, transaction isolation) only exist in the
// real database. Because the ledger tables are append-only, tests cannot clean
// up after themselves either, so every test gets a fresh database instead.
//
// The PostgreSQL server is a Docker container the tests start themselves,
// with testcontainers-go: one per package, started by the first test that
// needs a database and removed when the package's tests are done (see Main).
// Nothing but Docker has to be running beforehand.
//
// To use a PostgreSQL that is already running instead, set
// LEDGER_TEST_DATABASE_URL to a URL with permission to create databases:
//
//	LEDGER_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
//
// Without Docker and without that variable the tests fail. They are not
// skipped: a skipped test passes without having tested anything.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/MarcHuang168/ledger/internal/store"
)

// EnvVar names the environment variable that points the tests at a running
// PostgreSQL instead of a container of their own.
const EnvVar = "LEDGER_TEST_DATABASE_URL"

// image is the PostgreSQL the tests run against: the same major version as
// the Makefile, docker-compose.yml and CI use.
const image = "postgres:16"

// maxConns is the pool size of each test database. It must stay well below
// PostgreSQL's default limit of 100 connections for the whole server.
// `go test ./...` runs the packages in parallel. When EnvVar points them all
// at one server they share that limit: with 64 per pool, five packages on an
// 18-core machine went over it and the server refused connections. With a
// container per package the limit is per package, but one package still has
// several pools open at a time. Tests that start more goroutines than this
// simply queue for a connection; they still contend on the same rows.
const maxConns = 12

// server is the PostgreSQL that this test binary uses, found or started once.
var server struct {
	once      sync.Once
	adminURL  string
	err       error
	container *postgres.PostgresContainer // nil when EnvVar is set
}

// Main runs a package's tests and then removes the PostgreSQL container, if
// the tests started one. Every package that uses testdb calls it:
//
//	func TestMain(m *testing.M) { os.Exit(testdb.Main(m)) }
//
// If a test binary dies before it gets here, testcontainers' reaper removes
// the container a few seconds later.
func Main(m *testing.M) int {
	code := m.Run()
	if server.container != nil {
		if err := testcontainers.TerminateContainer(server.container); err != nil {
			fmt.Fprintln(os.Stderr, "testdb: remove the PostgreSQL container:", err)
		}
	}
	return code
}

// serverURL returns the URL of a database in which test databases can be
// created, starting the container on first use.
func serverURL(t testing.TB) string {
	t.Helper()
	server.once.Do(func() {
		if url := os.Getenv(EnvVar); url != "" {
			server.adminURL = url
			return
		}
		server.adminURL, server.err = startContainer()
	})
	if server.err != nil {
		t.Fatalf("start PostgreSQL in Docker: %v\nIs Docker running? To use an existing PostgreSQL instead, set %s.", server.err, EnvVar)
	}
	return server.adminURL
}

// startContainer runs PostgreSQL in Docker and waits until it accepts
// connections. The testcontainers module starts it with fsync=off, which is
// fine here: no test stops PostgreSQL, so nothing depends on what reaches the
// disk.
func startContainer() (string, error) {
	useDockerContext()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := postgres.Run(ctx, image,
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		postgres.WithDatabase("postgres"),
		postgres.BasicWaitStrategies(),
	)
	// Kept even on error: a container that started but never became ready
	// still has to be removed by Main.
	server.container = container
	if err != nil {
		return "", err
	}
	return container.ConnectionString(ctx, "sslmode=disable")
}

// useDockerContext points testcontainers at the Docker engine the docker
// command line uses. testcontainers looks at DOCKER_HOST and at
// /var/run/docker.sock, but not at the command line's current context, which
// is how Colima and similar tools are selected. Without this the tests do not
// find Docker on such a machine.
func useDockerContext() {
	if os.Getenv("DOCKER_HOST") != "" {
		return
	}
	if _, err := os.Stat("/var/run/docker.sock"); err == nil {
		return
	}
	out, err := exec.Command("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}").Output()
	host := strings.TrimSpace(string(out))
	if err != nil || host == "" {
		return
	}
	os.Setenv("DOCKER_HOST", host)
	// The reaper container mounts the Docker socket by its path inside the
	// Docker host, which is a virtual machine here, not by its path on this
	// machine.
	if os.Getenv("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE") == "" {
		os.Setenv("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")
	}
}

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

	adminURL := serverURL(t)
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
