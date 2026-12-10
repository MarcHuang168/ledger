// Command chaos is the load and fault-injection harness for the ledger.
//
// It loads a dataset (accounts, opening balances, payment history), starts
// the real server binary with Toxiproxy on both sides of it, drives
// concurrent operations at it, and while the load runs it
//
//   - kills the server process with SIGKILL and restarts it,
//   - loses requests and responses between the client and the server,
//   - slows down and cuts the link between the server and PostgreSQL,
//   - makes PostgreSQL terminate the server's connections,
//   - sends duplicate requests and reuses idempotency keys.
//
// Every operation is retried until the server gives a definitive answer.
// When the load is done the harness connects to the database directly and
// checks that the ledger is exactly where the acknowledged answers say it
// should be: no balance drift, no duplicate, no lost operation, all
// invariants intact. The result is written as a JSON report.
//
// Run with -no-faults for a clean throughput and latency measurement, and
// with -profile marketplace for a workload shaped like a payments platform.
// With -no-faults there is no proxy anywhere: the load generator talks to the
// server and the server to PostgreSQL directly, so the numbers are the
// service's and not the proxy's.
//
// Exit status: 0 the run passed, 1 the ledger is wrong, 2 the harness could
// not run, 3 the run is invalid because a fault that was switched on never
// happened (see invalidReasons).
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
)

// applicationName tags the server's database connections so the harness can
// terminate exactly those and nothing else.
const applicationName = "ledger-chaos-target"

type config struct {
	DatabaseURL    string        `json:"-"`
	ServerBin      string        `json:"-"`
	ServerAddr     string        `json:"-"`
	Out            string        `json:"-"`
	Profile        string        `json:"profile"`
	Dataset        string        `json:"dataset"`
	Transfers      int           `json:"operations"`
	Workers        int           `json:"workers"`
	Accounts       int           `json:"uniform_accounts"`
	Customers      int           `json:"marketplace_customers"`
	Merchants      int           `json:"marketplace_merchants"`
	FeeAccounts    int           `json:"marketplace_fee_accounts"`
	History        int           `json:"marketplace_history_payments"`
	ReadsPerWrite  int           `json:"reads_per_write"`
	InitialBalance int64         `json:"initial_balance"`
	MaxAmount      int64         `json:"uniform_max_amount"`
	HotFraction    float64       `json:"uniform_hot_fraction"`
	Overdraft      float64       `json:"overdraft_probability"`
	Duplicate      float64       `json:"duplicate_probability"`
	Reuse          float64       `json:"key_reuse_probability"`
	DropRequest    float64       `json:"drop_request_probability"`
	DropResponse   float64       `json:"drop_response_probability"`
	KillEvery      time.Duration `json:"-"`
	DBKillEvery    time.Duration `json:"-"`
	DBCutEvery     time.Duration `json:"-"`
	DBCutFor       time.Duration `json:"-"`
	DBSlowEvery    time.Duration `json:"-"`
	DBSlowFor      time.Duration `json:"-"`
	DBLatency      time.Duration `json:"-"`
	Timeout        time.Duration `json:"-"`
	Seed           uint64        `json:"seed"`
	NoFaults       bool          `json:"no_faults"`
	LoadOnly       bool          `json:"-"`
	ServerDBConns  int           `json:"server_db_max_conns"`

	// Durations again, as strings, so the JSON report is readable.
	KillEveryText   string `json:"kill_server_every"`
	DBKillEveryText string `json:"terminate_db_connections_every"`
	DBCutEveryText  string `json:"cut_db_link_every"`
	DBCutForText    string `json:"cut_db_link_for"`
	DBSlowEveryText string `json:"slow_db_link_every"`
	DBSlowForText   string `json:"slow_db_link_for"`
	DBLatencyText   string `json:"slow_db_link_latency"`
	TimeoutText     string `json:"client_timeout"`
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.DatabaseURL, "database-url", os.Getenv("DATABASE_URL"), "PostgreSQL URL (default $DATABASE_URL)")
	flag.StringVar(&c.ServerBin, "server-bin", "bin/server", "path to the ledger server binary")
	flag.StringVar(&c.ServerAddr, "server-addr", "127.0.0.1:18080", "address the server under test listens on")
	flag.StringVar(&c.Out, "out", "results", "directory for the JSON report and the server log")

	flag.StringVar(&c.Profile, "profile", profileUniform, "workload shape: uniform (random two-party transfers) or marketplace (payments platform)")
	flag.StringVar(&c.Dataset, "dataset", "", "name of the dataset to load or reuse (default: a new one per run)")
	flag.IntVar(&c.Transfers, "transfers", 100_000, "number of logical write operations")
	flag.IntVar(&c.Workers, "workers", 64, "concurrent clients")
	flag.Int64Var(&c.InitialBalance, "initial-balance", 1_000_000, "opening balance of each customer account, in cents")

	flag.IntVar(&c.Accounts, "accounts", 100, "uniform: number of accounts")
	flag.Int64Var(&c.MaxAmount, "max-amount", 5_000, "uniform: largest transfer, in cents")
	flag.Float64Var(&c.HotFraction, "hot-fraction", 0.2, "uniform: share of transfers between two hot accounts (A->B racing B->A)")

	flag.IntVar(&c.Customers, "customers", 100_000, "marketplace: number of customer accounts")
	flag.IntVar(&c.Merchants, "merchants", 1_000, "marketplace: number of merchant accounts")
	flag.IntVar(&c.FeeAccounts, "fee-accounts", 1, "marketplace: number of accounts the platform fee is spread over (1 = a single fee account in every payment)")
	flag.IntVar(&c.History, "history", 1_000_000, "marketplace: past payments to load before the run")
	flag.IntVar(&c.ReadsPerWrite, "reads-per-write", 2, "marketplace: read requests (balance, statement) sent after each write")

	flag.Float64Var(&c.Overdraft, "overdraft", 0.02, "probability an operation asks for more than exists (must be refused)")
	flag.Float64Var(&c.Duplicate, "duplicate", 0.05, "probability an operation is sent as 3 concurrent copies")
	flag.Float64Var(&c.Reuse, "reuse", 0.01, "probability a key is reused with a different body (must be refused)")
	flag.Float64Var(&c.DropRequest, "drop-request", 0.01, "probability a request is lost before the server sees it")
	flag.Float64Var(&c.DropResponse, "drop-response", 0.02, "probability a response is lost after the server committed")
	flag.DurationVar(&c.KillEvery, "kill-every", 5*time.Second, "average time between SIGKILLs of the server (0 disables)")
	flag.DurationVar(&c.DBKillEvery, "db-kill-every", 7*time.Second, "average time between terminations of the server's DB connections by PostgreSQL (0 disables)")
	flag.DurationVar(&c.DBCutEvery, "db-cut-every", 11*time.Second, "average time between cuts of the link from the server to PostgreSQL (0 disables)")
	flag.DurationVar(&c.DBCutFor, "db-cut-for", 300*time.Millisecond, "how long the link to PostgreSQL stays cut")
	flag.DurationVar(&c.DBSlowEvery, "db-slow-every", 13*time.Second, "average time between slow periods on the link from the server to PostgreSQL (0 disables)")
	flag.DurationVar(&c.DBSlowFor, "db-slow-for", 3*time.Second, "how long a slow period lasts")
	flag.DurationVar(&c.DBLatency, "db-latency", 150*time.Millisecond, "delay added to every answer from PostgreSQL during a slow period")
	flag.DurationVar(&c.Timeout, "timeout", 2*time.Second, "client timeout per attempt")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for the workload's random choices")
	flag.BoolVar(&c.NoFaults, "no-faults", false, "disable every fault: plain throughput and latency benchmark")
	flag.BoolVar(&c.LoadOnly, "load-only", false, "load the dataset and stop, to prepare a database that later runs are copied from")
	flag.IntVar(&c.ServerDBConns, "server-db-conns", 32, "connection pool size given to the server")
	flag.Parse()

	if c.NoFaults || c.LoadOnly {
		c.NoFaults = true
		c.Overdraft, c.Duplicate, c.Reuse, c.DropRequest, c.DropResponse = 0, 0, 0, 0, 0
		c.KillEvery, c.DBKillEvery, c.DBCutEvery, c.DBSlowEvery = 0, 0, 0, 0
	}
	if c.DBCutEvery == 0 {
		c.DBCutFor = 0
	}
	if c.DBSlowEvery == 0 {
		c.DBSlowFor, c.DBLatency = 0, 0
	}
	if c.Profile == profileUniform {
		c.Customers, c.Merchants, c.FeeAccounts, c.History, c.ReadsPerWrite = 0, 0, 0, 0, 0
	} else {
		c.Accounts, c.MaxAmount, c.HotFraction = 0, 0, 0
	}
	c.KillEveryText, c.DBKillEveryText, c.TimeoutText = c.KillEvery.String(), c.DBKillEvery.String(), c.Timeout.String()
	c.DBCutEveryText, c.DBCutForText = c.DBCutEvery.String(), c.DBCutFor.String()
	c.DBSlowEveryText, c.DBSlowForText, c.DBLatencyText = c.DBSlowEvery.String(), c.DBSlowFor.String(), c.DBLatency.String()
	return c
}

func (c config) validate() error {
	switch {
	case c.DatabaseURL == "":
		return fmt.Errorf("set -database-url or DATABASE_URL")
	case c.Workers < 1 || c.Transfers < 1 || c.InitialBalance < 1:
		return fmt.Errorf("need at least 1 worker, 1 operation and a positive initial balance")
	case c.Profile == profileUniform && (c.Accounts < 2 || c.MaxAmount < 1):
		return fmt.Errorf("uniform profile needs at least 2 accounts and max-amount >= 1")
	case c.Profile == profileMarketplace && (c.Customers < 10 || c.Merchants < 10 || c.History < 0 || c.ReadsPerWrite < 0):
		return fmt.Errorf("marketplace profile needs at least 10 customers and 10 merchants")
	case c.Profile == profileMarketplace && (c.FeeAccounts < 1 || c.FeeAccounts > 999):
		return fmt.Errorf("fee-accounts must be between 1 and 999")
	case c.Profile != profileUniform && c.Profile != profileMarketplace:
		return fmt.Errorf("unknown profile %q: use uniform or marketplace", c.Profile)
	case c.Dataset != "" && !datasetNameRE.MatchString(c.Dataset):
		return fmt.Errorf("dataset name must be 1-16 lowercase letters or digits")
	case c.DropRequest < 0 || c.DropResponse < 0 || c.DropRequest+c.DropResponse > 1:
		return fmt.Errorf("drop-request and drop-response are probabilities and may not add up to more than 1")
	case c.DBCutEvery > 0 && c.DBCutFor <= 0:
		return fmt.Errorf("db-cut-for must be positive when db-cut-every is set")
	case c.DBSlowEvery > 0 && (c.DBSlowFor <= 0 || c.DBLatency < time.Millisecond):
		return fmt.Errorf("db-slow-for must be positive and db-latency at least 1ms when db-slow-every is set")
	}
	return nil
}

// The three outcomes of a run that got as far as verification.
const (
	verdictPass    = "PASS"
	verdictFail    = "FAIL"    // the ledger is wrong
	verdictInvalid = "INVALID" // the ledger is right, but the run did not test what it was set up to test
)

func main() {
	cfg := parseFlags()
	r, err := run(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(2)
	}
	switch r.Verdict {
	case verdictFail:
		os.Exit(1)
	case verdictInvalid:
		for _, reason := range r.InvalidBecause {
			fmt.Fprintln(os.Stderr, "chaos: invalid run:", reason)
		}
		os.Exit(3)
	}
}

// faultCounts is how often each fault happened during a run.
type faultCounts struct {
	serverKills      int64
	dbTerminated     int64 // connections closed by PostgreSQL
	dbCuts           int64
	dbSlowPeriods    int64
	requestsDropped  int64
	responsesDropped int64
	// lossyAnswered counts requests that were sent through a proxy that
	// loses them and were answered all the same.
	lossyAnswered int64
}

// invalidReasons lists why a run has not tested what it was set up to test:
// a fault that was switched on did not happen once, or did not have its
// effect. A 5,000-transfer run used to finish before the first SIGKILL and
// still reported success. Such a run must be made longer or its faults more
// frequent, so it is reported as invalid instead of passed.
func invalidReasons(cfg config, n faultCounts) []string {
	reasons := []string{}
	never := func(switchedOn bool, count int64, format string, args ...any) {
		if switchedOn && count == 0 {
			reasons = append(reasons, fmt.Sprintf(format, args...))
		}
	}
	never(cfg.KillEvery > 0, n.serverKills,
		"server kills are on (-kill-every %s) but the server was never killed", cfg.KillEvery)
	never(cfg.DBKillEvery > 0, n.dbTerminated,
		"database disconnects are on (-db-kill-every %s) but PostgreSQL never terminated a connection", cfg.DBKillEvery)
	never(cfg.DBCutEvery > 0, n.dbCuts,
		"database link cuts are on (-db-cut-every %s) but the link was never cut", cfg.DBCutEvery)
	never(cfg.DBSlowEvery > 0, n.dbSlowPeriods,
		"slow periods on the database link are on (-db-slow-every %s) but there never was one", cfg.DBSlowEvery)
	never(cfg.DropRequest > 0, n.requestsDropped,
		"lost requests are on (-drop-request %g) but no request was lost", cfg.DropRequest)
	never(cfg.DropResponse > 0, n.responsesDropped,
		"lost responses are on (-drop-response %g) but no response was lost", cfg.DropResponse)
	if n.lossyAnswered > 0 {
		reasons = append(reasons, fmt.Sprintf(
			"%d requests sent through a proxy that loses them were answered: the fault injection is broken", n.lossyAnswered))
	}
	return reasons
}

func run(cfg config) (report, error) {
	if err := cfg.validate(); err != nil {
		return report{}, err
	}
	if err := os.MkdirAll(cfg.Out, 0o755); err != nil {
		return report{}, err
	}

	var idBytes [4]byte
	rand.Read(idBytes[:])
	runID := hex.EncodeToString(idBytes[:])
	if cfg.Dataset == "" {
		cfg.Dataset = runID
	}
	startedAt := time.Now().UTC()
	fmt.Printf("chaos run %s: profile %s, %d operations, %d workers\n", runID, cfg.Profile, cfg.Transfers, cfg.Workers)

	ctx := context.Background()
	admin, err := store.Open(ctx, cfg.DatabaseURL, 4)
	if err != nil {
		return report{}, err
	}
	defer admin.Close()

	// --- put Toxiproxy on both sides of the server, unless nothing is to fail ---
	serverURL, err := withApplicationName(cfg.DatabaseURL, applicationName)
	if err != nil {
		return report{}, err
	}
	var proxies *network
	if !cfg.NoFaults {
		databaseAddr, err := hostPort(cfg.DatabaseURL)
		if err != nil {
			return report{}, err
		}
		// Not closed: Toxiproxy's goroutines still log for a moment after
		// the proxies are removed, and the process ends right after the run.
		toxiproxyLog, err := os.Create(filepath.Join(cfg.Out, "chaos-"+runID+"-toxiproxy.log"))
		if err != nil {
			return report{}, err
		}
		if proxies, err = startNetwork(cfg.ServerAddr, databaseAddr, toxiproxyLog); err != nil {
			return report{}, err
		}
		defer proxies.close()
		// The server reaches PostgreSQL through the proxy; the harness's own
		// connection (admin) does not, so it can always verify.
		if serverURL, err = withHost(serverURL, proxies.dbLink.Listen); err != nil {
			return report{}, err
		}
	}

	// --- start the server under test (it also creates the schema) -------------
	logFile, err := os.Create(filepath.Join(cfg.Out, "chaos-"+runID+"-server.log"))
	if err != nil {
		return report{}, err
	}
	defer logFile.Close()

	server := &serverProcess{
		bin:     cfg.ServerBin,
		addr:    cfg.ServerAddr,
		logFile: logFile,
		env: append(os.Environ(),
			"DATABASE_URL="+serverURL,
			"ADDR="+cfg.ServerAddr,
			fmt.Sprintf("DB_MAX_CONNS=%d", cfg.ServerDBConns),
			"RECON_INTERVAL=0",
			"LOG_LEVEL=warn",
		),
	}
	if err := server.start(); err != nil {
		return report{}, err
	}
	defer server.kill()

	// --- load the dataset -----------------------------------------------------
	data := dataset{name: cfg.Dataset, customers: cfg.Customers, merchants: cfg.Merchants, fees: cfg.FeeAccounts}
	if cfg.Profile == profileUniform {
		data.customers = cfg.Accounts
	}
	seedStart := time.Now()
	reused, err := data.seed(ctx, admin, cfg.InitialBalance, cfg.History)
	if err != nil {
		return report{}, err
	}
	seedSeconds := time.Since(seedStart).Seconds()
	if cfg.LoadOnly {
		return report{Verdict: verdictPass, Passed: true}, nil
	}

	var transport http.RoundTripper = &http.Transport{
		MaxIdleConns:        cfg.Workers * 8,
		MaxIdleConnsPerHost: cfg.Workers * 8,
	}
	baseURL := "http://" + cfg.ServerAddr
	var router *faultRouter
	if proxies != nil {
		router = &faultRouter{
			apiAddr:          proxies.api.Listen,
			loseRequestAddr:  proxies.apiLoseRequest.Listen,
			loseResponseAddr: proxies.apiLoseResponse.Listen,
			loseRequest:      cfg.DropRequest,
			loseResponse:     cfg.DropResponse,
			pooled:           transport,
			once:             &http.Transport{DisableKeepAlives: true},
		}
		transport = router
		baseURL = "http://" + proxies.api.Listen
	}
	w := &workload{
		cfg:      cfg,
		runID:    runID,
		baseURL:  baseURL,
		data:     data,
		client:   &http.Client{Transport: transport},
		expected: make([]atomic.Int64, data.size()),
	}
	if cfg.Profile == profileMarketplace {
		w.customerZipf = newZipf(data.customers, customerSkew)
		w.merchantZipf = newZipf(data.merchants, merchantSkew)
	}

	// The model starts from what is in the database now.
	var before sizes
	if before, err = snapshot(ctx, admin, w); err != nil {
		return report{}, fmt.Errorf("read starting balances: %w", err)
	}
	fmt.Printf("database before the run: %d accounts, %d transactions, %d entries\n",
		before.Accounts, before.Transactions, before.Entries)

	// --- start the fault injectors ---------------------------------------------
	stop := make(chan struct{})
	var dbTerminated atomic.Int64
	var faultLoops []<-chan error
	startLoop := func(loop func() error) {
		done := make(chan error, 1)
		go func() { done <- loop() }()
		faultLoops = append(faultLoops, done)
	}
	if cfg.KillEvery > 0 {
		startLoop(func() error {
			if err := server.killLoop(cfg.KillEvery, stop); err != nil {
				return fmt.Errorf("restart server: %w", err)
			}
			return nil
		})
	}
	if cfg.DBKillEvery > 0 {
		startLoop(func() error {
			dbKillLoop(admin, applicationName, cfg.DBKillEvery, stop, &dbTerminated)
			return nil
		})
	}
	if cfg.DBCutEvery > 0 {
		startLoop(func() error { return proxies.cutDatabaseLoop(cfg.DBCutEvery, cfg.DBCutFor, stop) })
	}
	if cfg.DBSlowEvery > 0 {
		startLoop(func() error {
			return proxies.slowDatabaseLoop(cfg.DBSlowEvery, cfg.DBSlowFor, cfg.DBLatency, stop)
		})
	}

	progressDone := make(chan struct{})
	go reportProgress(w, server, stop, progressDone)

	sampler := &connectionSampler{}
	samplerDone := make(chan struct{})
	go func() {
		sampler.run(admin, applicationName, stop)
		close(samplerDone)
	}()

	// --- run the workload ------------------------------------------------------
	workloadStart := time.Now()
	w.run()
	elapsed := time.Since(workloadStart)

	close(stop)
	<-progressDone
	<-samplerDone
	for _, done := range faultLoops {
		if err := <-done; err != nil {
			return report{}, err
		}
	}

	// --- verify, straight from the database -----------------------------------
	fmt.Println("workload finished, verifying...")
	verification, err := verify(ctx, admin, w)
	if err != nil {
		return report{}, fmt.Errorf("verify: %w", err)
	}

	faults := faultCounts{serverKills: server.kills.Load(), dbTerminated: dbTerminated.Load()}
	if proxies != nil {
		faults.dbCuts, faults.dbSlowPeriods = proxies.dbCuts.Load(), proxies.dbSlowPeriods.Load()
		faults.requestsDropped, faults.responsesDropped = router.requestsDropped.Load(), router.responsesDropped.Load()
		faults.lossyAnswered = router.answered.Load()
	}
	r := buildReport(ctx, admin, cfg, runID, startedAt, elapsed, w, faults, verification)
	r.Dataset.Name, r.Dataset.Reused, r.Dataset.LoadSeconds = data.name, reused, round(seedSeconds, 1)
	r.Dataset.Before = before
	r.ConnectionStates = sampler.averages()

	reportPath := filepath.Join(cfg.Out, "chaos-"+runID+".json")
	out, _ := json.MarshalIndent(r, "", "  ")
	if err := os.WriteFile(reportPath, append(out, '\n'), 0o644); err != nil {
		return report{}, err
	}
	printSummary(r, reportPath)
	return r, nil
}

// sizes is the row count of the three main tables.
type sizes struct {
	Accounts     int64 `json:"accounts"`
	Transactions int64 `json:"transactions"`
	Entries      int64 `json:"entries"`
}

// snapshot loads the current balance of every account of the dataset into the
// model and returns the size of the database.
func snapshot(ctx context.Context, db *pgxpool.Pool, w *workload) (sizes, error) {
	var s sizes
	if err := db.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM accounts),
		       (SELECT count(*) FROM transactions),
		       (SELECT count(*) FROM entries)`,
	).Scan(&s.Accounts, &s.Transactions, &s.Entries); err != nil {
		return s, err
	}

	rows, err := db.Query(ctx, `SELECT id, balance FROM accounts WHERE name LIKE $1`, w.data.namePattern())
	if err != nil {
		return s, err
	}
	defer rows.Close()
	loaded := 0
	for rows.Next() {
		var (
			id      string
			balance int64
		)
		if err := rows.Scan(&id, &balance); err != nil {
			return s, err
		}
		if i, ok := w.data.indexOf(id); ok {
			w.expected[i].Store(balance)
			loaded++
		}
	}
	if err := rows.Err(); err != nil {
		return s, err
	}
	if loaded != w.data.size() {
		return s, fmt.Errorf("found %d accounts of dataset %q, expected %d", loaded, w.data.name, w.data.size())
	}
	return s, nil
}

func reportProgress(w *workload, server *serverProcess, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	start := time.Now()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			resolved := w.succeeded.Load() + w.refused.Load()
			fmt.Printf("  %6.0fs  %d/%d operations resolved  (%.0f/s, %d server kills)\n",
				time.Since(start).Seconds(), resolved, w.cfg.Transfers,
				float64(resolved)/time.Since(start).Seconds(), server.kills.Load())
		}
	}
}

// --- verification ------------------------------------------------------------

type verification struct {
	Reconciliation recon.Report `json:"reconciliation"`

	// The model's balances against the database's.
	AccountsChecked   int   `json:"accounts_checked"`
	AccountsWithDrift int   `json:"accounts_with_drift"`
	BalanceDrift      int64 `json:"balance_drift_cents"` // sum of |expected - actual|

	// Operations acknowledged with 201 against transactions in the database.
	Acknowledged int64 `json:"acknowledged_operations"`
	Committed    int64 `json:"committed_transactions"`
	Duplicates   int64 `json:"duplicate_transactions"` // one logical operation committed more than once
	Lost         int64 `json:"lost_operations"`        // acknowledged but not in the database

	// All balances of the dataset, funding account included, must sum to zero.
	NetBalance int64 `json:"net_balance_cents"`
}

func verify(ctx context.Context, db *pgxpool.Pool, w *workload) (verification, error) {
	var v verification
	var err error
	if v.Reconciliation, err = recon.Run(ctx, db); err != nil {
		return v, err
	}

	// Balances.
	rows, err := db.Query(ctx, `SELECT id, balance FROM accounts WHERE name LIKE $1`, w.data.namePattern())
	if err != nil {
		return v, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id      string
			balance int64
		)
		if err := rows.Scan(&id, &balance); err != nil {
			return v, err
		}
		v.NetBalance += balance
		if id == w.data.worldID() {
			continue
		}
		i, known := w.data.indexOf(id)
		if !known {
			return v, fmt.Errorf("unknown account %s in dataset %q", id, w.data.name)
		}
		v.AccountsChecked++
		if diff := balance - w.expected[i].Load(); diff != 0 {
			v.AccountsWithDrift++
			if diff < 0 {
				diff = -diff
			}
			v.BalanceDrift += diff
		}
	}
	if err := rows.Err(); err != nil {
		return v, err
	}

	// Transactions. Each logical operation wrote its unique key into the
	// description, so duplicates can be counted without consulting the
	// idempotency table that is under test.
	var committed, distinct int64
	if err := db.QueryRow(ctx,
		`SELECT count(*), count(DISTINCT description) FROM transactions WHERE description LIKE $1`,
		"chaos-"+w.runID+"-t-%",
	).Scan(&committed, &distinct); err != nil {
		return v, err
	}
	v.Acknowledged = w.succeeded.Load()
	v.Committed = committed
	v.Duplicates = committed - distinct
	v.Lost = v.Acknowledged - distinct
	return v, nil
}

// --- report ------------------------------------------------------------------

type report struct {
	RunID       string    `json:"run_id"`
	StartedAt   time.Time `json:"started_at"`
	FinishedAt  time.Time `json:"finished_at"`
	Environment struct {
		Go                string `json:"go"`
		OS                string `json:"os"`
		Arch              string `json:"arch"`
		CPUs              int    `json:"cpus"`
		Postgres          string `json:"postgres"`
		Toxiproxy         string `json:"toxiproxy"` // empty when the run had no faults and so no proxy
		Fsync             string `json:"postgres_fsync"`
		SynchronousCommit string `json:"postgres_synchronous_commit"`
	} `json:"environment"`
	Config  config `json:"config"`
	Dataset struct {
		Name        string  `json:"name"`
		Reused      bool    `json:"reused"`
		LoadSeconds float64 `json:"load_seconds"`
		Before      sizes   `json:"before_run"`
	} `json:"dataset"`
	Workload struct {
		Operations     int              `json:"operations"`
		Succeeded      int64            `json:"succeeded"`
		Refused        int64            `json:"refused_insufficient_funds"`
		ByKind         map[string]int64 `json:"succeeded_by_kind"`
		HTTPAttempts   int64            `json:"http_attempts"`
		ElapsedSeconds float64          `json:"elapsed_seconds"`
		// PerSecond counts every operation that got its definitive answer,
		// refusals included. CommittedPerSecond counts only those that moved
		// money, which is the throughput of the ledger.
		PerSecond          float64 `json:"operations_per_second"`
		CommittedPerSecond float64 `json:"committed_per_second"`
		// EndToEnd is what a client waits for an operation, retries and the
		// pauses between them included. Attempt is the answering attempt alone
		// (see answer in workload.go).
		EndToEnd latencySummary `json:"end_to_end_latency_ms"`
		Attempt  latencySummary `json:"answering_attempt_latency_ms"`
	} `json:"workload"`
	Reads struct {
		Succeeded        int64   `json:"succeeded"`
		Failed           int64   `json:"failed"`
		PerSecond        float64 `json:"reads_per_second"`
		LatencyP50Millis float64 `json:"latency_p50_ms"`
		LatencyP99Millis float64 `json:"latency_p99_ms"`
	} `json:"reads"`
	// ConnectionStates is the average number of the server's database
	// connections found in each state while the workload ran.
	ConnectionStates map[string]float64 `json:"server_db_connections_avg"`
	Faults           struct {
		ServerKills             int64 `json:"server_kills"`
		DBConnectionsTerminated int64 `json:"db_connections_terminated"`
		DBLinkCuts              int64 `json:"db_link_cuts"`
		DBLinkSlowPeriods       int64 `json:"db_link_slow_periods"`
		RequestsDropped         int64 `json:"requests_dropped"`
		ResponsesDropped        int64 `json:"responses_dropped"`
		TotalInjected           int64 `json:"total_injected"`
		DuplicateRequestGroups  int64 `json:"duplicate_request_groups"`
		KeyReuseProbes          int64 `json:"key_reuse_probes"`
		ClientNetworkErrors     int64 `json:"client_network_errors"`
		ClientTimeouts          int64 `json:"client_timeouts"` // part of client_network_errors
		RetryableResponses      int64 `json:"retryable_responses"`
		Retries                 int64 `json:"retries"`
	} `json:"faults"`
	Verification verification `json:"verification"`
	Violations   struct {
		MismatchedDuplicateReplies int64    `json:"mismatched_duplicate_replies"`
		KeyReuseAccepted           int64    `json:"key_reuse_accepted"`
		UnexpectedAnswers          int64    `json:"unexpected_answers"`
		InternalErrors             int64    `json:"internal_errors"` // 500 answers, to writes and reads
		UnresolvedOperations       int64    `json:"unresolved_operations"`
		Details                    []string `json:"details"`
	} `json:"violations"`
	// InvalidBecause is why the run did not test what it was set up to test
	// (see invalidReasons). Not empty turns a PASS into INVALID.
	InvalidBecause []string `json:"invalid_because"`
	Verdict        string   `json:"verdict"` // PASS, FAIL or INVALID
	Passed         bool     `json:"passed"`
}

func buildReport(ctx context.Context, db *pgxpool.Pool, cfg config, runID string, startedAt time.Time, elapsed time.Duration,
	w *workload, faults faultCounts, v verification) report {

	var r report
	r.RunID, r.StartedAt, r.FinishedAt, r.Config, r.Verification = runID, startedAt, time.Now().UTC(), cfg, v

	r.Environment.Go, r.Environment.OS, r.Environment.Arch, r.Environment.CPUs =
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU()
	db.QueryRow(ctx, `SELECT current_setting('server_version'), current_setting('fsync'), current_setting('synchronous_commit')`).
		Scan(&r.Environment.Postgres, &r.Environment.Fsync, &r.Environment.SynchronousCommit)
	if !cfg.NoFaults {
		r.Environment.Toxiproxy = toxiproxyVersion()
	}

	r.Workload.Operations = cfg.Transfers
	r.Workload.Succeeded = w.succeeded.Load()
	r.Workload.Refused = w.refused.Load()
	r.Workload.ByKind = map[string]int64{}
	for kind, name := range kindNames {
		if n := w.byKind[kind].Load(); n > 0 {
			r.Workload.ByKind[name] = n
		}
	}
	r.Workload.HTTPAttempts = w.attempts.Load()
	r.Workload.ElapsedSeconds = round(elapsed.Seconds(), 3)
	r.Workload.PerSecond = round(float64(r.Workload.Succeeded+r.Workload.Refused)/elapsed.Seconds(), 1)
	r.Workload.CommittedPerSecond = round(float64(r.Workload.Succeeded)/elapsed.Seconds(), 1)
	r.Workload.EndToEnd = summarize(w.endToEnd)
	r.Workload.Attempt = summarize(w.latencies)

	r.Reads.Succeeded = w.reads.Load()
	r.Reads.Failed = w.readErrors.Load()
	r.Reads.PerSecond = round(float64(r.Reads.Succeeded)/elapsed.Seconds(), 1)
	sort.Slice(w.readLatencies, func(i, j int) bool { return w.readLatencies[i] < w.readLatencies[j] })
	r.Reads.LatencyP50Millis = percentile(w.readLatencies, 0.50)
	r.Reads.LatencyP99Millis = percentile(w.readLatencies, 0.99)

	r.Faults.ServerKills = faults.serverKills
	r.Faults.DBConnectionsTerminated = faults.dbTerminated
	r.Faults.DBLinkCuts = faults.dbCuts
	r.Faults.DBLinkSlowPeriods = faults.dbSlowPeriods
	r.Faults.RequestsDropped = faults.requestsDropped
	r.Faults.ResponsesDropped = faults.responsesDropped
	r.Faults.ClientNetworkErrors = w.networkErrors.Load()
	r.Faults.ClientTimeouts = w.clientTimeouts.Load()
	r.Faults.RetryableResponses = w.retryableStatus.Load()
	r.Faults.DuplicateRequestGroups = w.duplicateGroups.Load()
	r.Faults.KeyReuseProbes = w.reuseProbes.Load()
	r.Faults.Retries = r.Faults.ClientNetworkErrors + r.Faults.RetryableResponses
	r.Faults.TotalInjected = r.Faults.ServerKills + r.Faults.DBConnectionsTerminated +
		r.Faults.DBLinkCuts + r.Faults.DBLinkSlowPeriods +
		r.Faults.RequestsDropped + r.Faults.ResponsesDropped

	r.Violations.MismatchedDuplicateReplies = w.mismatchedReplies.Load()
	r.Violations.KeyReuseAccepted = w.reuseAccepted.Load()
	r.Violations.UnexpectedAnswers = w.unexpected.Load()
	r.Violations.InternalErrors = w.internalErrors.Load()
	r.Violations.UnresolvedOperations = w.unresolved.Load()
	r.Violations.Details = w.problems
	if r.Violations.Details == nil {
		r.Violations.Details = []string{}
	}

	r.InvalidBecause = invalidReasons(cfg, faults)

	correct := r.correct(w.data.size())
	// A wrong ledger outranks an invalid run: it is the more important news.
	switch {
	case !correct:
		r.Verdict = verdictFail
	case len(r.InvalidBecause) > 0:
		r.Verdict = verdictInvalid
	default:
		r.Verdict = verdictPass
	}
	r.Passed = r.Verdict == verdictPass
	return r
}

// correct reports whether the ledger and the server's answers were right:
// every check of the verification passed and no violation was counted.
// accounts is how many accounts the dataset has.
func (r report) correct(accounts int) bool {
	v := r.Verification
	return v.Reconciliation.OK &&
		v.AccountsChecked == accounts &&
		v.BalanceDrift == 0 &&
		v.Duplicates == 0 &&
		v.Lost == 0 &&
		v.NetBalance == 0 &&
		r.Violations.MismatchedDuplicateReplies == 0 &&
		r.Violations.KeyReuseAccepted == 0 &&
		r.Violations.UnexpectedAnswers == 0 &&
		r.Violations.InternalErrors == 0 &&
		r.Violations.UnresolvedOperations == 0
}

func printSummary(r report, path string) {
	fmt.Printf(`
==================== chaos run %s: %s ====================
dataset %q (%s profile)
  before the run            %d accounts, %d transactions, %d entries
workload
  operations resolved       %d  (%d succeeded, %d refused for insufficient funds)
  succeeded by kind         %s
  elapsed                   %.1fs  (%.0f operations/s, %.0f committed/s)
  latency, end to end       p50 %.1fms  p95 %.1fms  p99 %.1fms  max %.1fms
  latency, last attempt     p50 %.1fms  p95 %.1fms  p99 %.1fms  max %.1fms
  reads                     %d  (%.0f/s, p50 %.1fms  p99 %.1fms, %d failed)
faults injected             %d
  server SIGKILLs           %d
  DB connections terminated %d
  DB link cuts              %d
  DB link slow periods      %d
  requests dropped          %d
  responses dropped         %d
  duplicate request groups  %d   key reuse probes %d
  client retries            %d  (%d after the client's own timeout)
verification
  reconciliation            ok=%t  (%d accounts, %d transactions, %d entries)
  balance drift             %d cents across %d of %d accounts
  duplicate transactions    %d
  lost operations           %d
  net balance               %d
  idempotency violations    %d
  unexpected / unresolved   %d / %d
  internal errors (500)     %d
report: %s
`,
		r.RunID, r.Verdict,
		r.Dataset.Name, r.Config.Profile,
		r.Dataset.Before.Accounts, r.Dataset.Before.Transactions, r.Dataset.Before.Entries,
		r.Workload.Succeeded+r.Workload.Refused, r.Workload.Succeeded, r.Workload.Refused,
		kindSummary(r.Workload.ByKind),
		r.Workload.ElapsedSeconds, r.Workload.PerSecond, r.Workload.CommittedPerSecond,
		r.Workload.EndToEnd.P50, r.Workload.EndToEnd.P95, r.Workload.EndToEnd.P99, r.Workload.EndToEnd.Max,
		r.Workload.Attempt.P50, r.Workload.Attempt.P95, r.Workload.Attempt.P99, r.Workload.Attempt.Max,
		r.Reads.Succeeded, r.Reads.PerSecond, r.Reads.LatencyP50Millis, r.Reads.LatencyP99Millis, r.Reads.Failed,
		r.Faults.TotalInjected,
		r.Faults.ServerKills, r.Faults.DBConnectionsTerminated, r.Faults.DBLinkCuts, r.Faults.DBLinkSlowPeriods,
		r.Faults.RequestsDropped, r.Faults.ResponsesDropped,
		r.Faults.DuplicateRequestGroups, r.Faults.KeyReuseProbes, r.Faults.Retries, r.Faults.ClientTimeouts,
		r.Verification.Reconciliation.OK, r.Verification.Reconciliation.Accounts,
		r.Verification.Reconciliation.Transactions, r.Verification.Reconciliation.Entries,
		r.Verification.BalanceDrift, r.Verification.AccountsWithDrift, r.Verification.AccountsChecked,
		r.Verification.Duplicates, r.Verification.Lost, r.Verification.NetBalance,
		r.Violations.MismatchedDuplicateReplies+r.Violations.KeyReuseAccepted,
		r.Violations.UnexpectedAnswers, r.Violations.UnresolvedOperations,
		r.Violations.InternalErrors,
		path)
	for _, d := range r.Violations.Details {
		fmt.Println("  violation:", d)
	}
	for _, reason := range r.InvalidBecause {
		fmt.Println("  invalid:", reason)
	}

	fmt.Printf("server's database connections during the run (average of %d configured):\n", r.Config.ServerDBConns)
	for _, state := range connectionStates {
		if n, ok := r.ConnectionStates[state.key]; ok {
			fmt.Printf("  %5.1f  %s\n", n, state.label)
		}
	}
}

// kindSummary formats the per-kind counts in a fixed order.
func kindSummary(byKind map[string]int64) string {
	s := ""
	for _, name := range kindNames {
		if n, ok := byKind[name]; ok {
			if s != "" {
				s += ", "
			}
			s += fmt.Sprintf("%s %d", name, n)
		}
	}
	return s
}

// --- small helpers -----------------------------------------------------------

// withApplicationName adds application_name to a PostgreSQL URL.
//
// Go encodes a space in a query string as "+". pgx does not decode "+" back
// to a space, so a parameter such as options=-c synchronous_commit=off would
// reach PostgreSQL as "-c+synchronous_commit=off" and be rejected. Spaces are
// therefore written as %20, which every parser reads the same way.
func withApplicationName(databaseURL, name string) (string, error) {
	u, err := url.Parse(databaseURL)
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}
	q := u.Query()
	q.Set("application_name", name)
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String(), nil
}

// hostPort returns the address a PostgreSQL URL points at, which is what the
// db proxy forwards to.
func hostPort(databaseURL string) (string, error) {
	u, err := url.Parse(databaseURL)
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("the database url needs a host: the harness puts a proxy in front of it")
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	return net.JoinHostPort(u.Hostname(), port), nil
}

// withHost points a PostgreSQL URL at another host:port and keeps everything
// else, the query string byte for byte (see withApplicationName).
func withHost(databaseURL, addr string) (string, error) {
	u, err := url.Parse(databaseURL)
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}
	u.Host = addr
	return u.String(), nil
}

// toxiproxyVersion is the version of the Toxiproxy module compiled into the
// harness, for the report.
func toxiproxyVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/Shopify/toxiproxy/v2" {
				return dep.Version
			}
		}
	}
	return "unknown"
}

// latencySummary is the distribution of one kind of latency, in milliseconds.
type latencySummary struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

// summarize sorts the durations in place.
func summarize(durations []time.Duration) latencySummary {
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	return latencySummary{
		P50: percentile(durations, 0.50),
		P95: percentile(durations, 0.95),
		P99: percentile(durations, 0.99),
		Max: percentile(durations, 1),
	}
}

// percentile returns the p-th percentile (0..1) of sorted durations, in ms.
func percentile(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p*float64(len(sorted))+0.5) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return round(float64(sorted[i])/float64(time.Millisecond), 2)
}

func round(v float64, decimals int) float64 {
	scale := 1.0
	for i := 0; i < decimals; i++ {
		scale *= 10
	}
	return float64(int64(v*scale+0.5)) / scale
}
