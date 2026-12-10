// Command server runs the ledger HTTP API.
//
// Configuration comes from environment variables:
//
//	DATABASE_URL     PostgreSQL URL (required)
//	ADDR             listen address              (default ":8080")
//	DB_MAX_CONNS     connection pool size        (default 32)
//	IDEMPOTENCY_TTL  how long keys are kept      (default 24h)
//	LOCK_TIMEOUT     max wait for a row lock     (default 3s)
//	REQUEST_TIMEOUT  max time per request        (default 10s)
//	RECON_TIMEOUT    max time for GET /admin/reconciliation (default 5m)
//	RECON_INTERVAL   reconciliation period, 0 disables (default 5m)
//	LOG_LEVEL        debug | info | warn | error (default info)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/MarcHuang168/ledger/internal/api"
	"github.com/MarcHuang168/ledger/internal/idem"
	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ledger server:", err)
		os.Exit(1)
	}
}

func run() error {
	var level slog.Level
	if err := level.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		return fmt.Errorf("LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	maxConns, err := strconv.Atoi(env("DB_MAX_CONNS", "32"))
	if err != nil || maxConns < 1 {
		return errors.New("DB_MAX_CONNS must be a positive integer")
	}
	ttl, err := envDuration("IDEMPOTENCY_TTL", "24h")
	if err != nil {
		return err
	}
	lockTimeout, err := envDuration("LOCK_TIMEOUT", "3s")
	if err != nil {
		return err
	}
	requestTimeout, err := envDuration("REQUEST_TIMEOUT", "10s")
	if err != nil {
		return err
	}
	reconTimeout, err := envDuration("RECON_TIMEOUT", "5m")
	if err != nil {
		return err
	}
	reconInterval, err := envDuration("RECON_INTERVAL", "5m")
	if err != nil {
		return err
	}

	// ctx is cancelled on SIGINT/SIGTERM and stops the background jobs.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, databaseURL, maxConns)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := store.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	idemStore := &idem.Store{DB: db, TTL: ttl, LockTimeout: lockTimeout}
	apiServer := &api.Server{
		DB: db, Idem: idemStore, Log: log,
		RequestTimeout: requestTimeout, ReconTimeout: reconTimeout,
	}

	go every(ctx, time.Hour, func() {
		purged, err := idemStore.Purge(ctx)
		if err != nil {
			log.Error("purge idempotency keys", "error", err)
			return
		}
		log.Info("purged expired idempotency keys", "count", purged)
	})
	if reconInterval > 0 {
		go every(ctx, reconInterval, func() {
			report, err := recon.Run(ctx, db)
			switch {
			case err != nil:
				log.Error("reconciliation failed to run", "error", err)
			case !report.OK:
				log.Error("RECONCILIATION FOUND VIOLATIONS", "report", report)
			default:
				log.Info("reconciliation ok",
					"accounts", report.Accounts, "transactions", report.Transactions, "entries", report.Entries)
			}
		})
	}

	httpServer := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// For the whole request, body included: a client that sends its
		// headers and then stalls must not hold a connection for ever. It
		// does not limit how long a handler runs after the body is read.
		ReadTimeout: 10 * time.Second,
		IdleTimeout: 2 * time.Minute,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.ListenAndServe() }()
	log.Info("ledger server listening", "addr", httpServer.Addr)

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// Graceful shutdown: stop accepting, let in-flight requests finish.
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return httpServer.Shutdown(shutdownCtx)
}

// every calls fn once per interval until ctx is cancelled.
func every(ctx context.Context, interval time.Duration, fn func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn()
		}
	}
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func envDuration(name, fallback string) (time.Duration, error) {
	d, err := time.ParseDuration(env(name, fallback))
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a duration such as 30s or 5m", name)
	}
	return d, nil
}
