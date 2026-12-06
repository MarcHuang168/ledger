package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shopify/toxiproxy/v2"
	toxiclient "github.com/Shopify/toxiproxy/v2/client"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// This file contains the fault injectors:
//
//	serverProcess  kills the ledger server with SIGKILL and restarts it
//	network        Toxiproxy on both sides of the server: loses requests and
//	               responses, and slows down or cuts the link to PostgreSQL
//	terminateDBConnections  makes PostgreSQL close the server's connections

// --- 1. process kills --------------------------------------------------------

// serverProcess runs the ledger server binary as a child process so that it
// can be killed at arbitrary moments.
type serverProcess struct {
	bin     string
	env     []string
	addr    string // host:port the server listens on
	logFile *os.File

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{} // closed when cmd has ended
	kills  atomic.Int64
}

// start runs the server and waits until it answers /healthz. A server that
// exits before that is started again, the way a process supervisor would: it
// gives up and exits when the database link is cut in the middle of its
// startup, which is a fault this harness injects.
func (s *serverProcess) start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	deadline := time.Now().Add(60 * time.Second)
	for {
		cmd := exec.Command(s.bin)
		cmd.Env = s.env
		cmd.Stdout = s.logFile
		cmd.Stderr = s.logFile
		if err := cmd.Start(); err != nil {
			return fmt.Errorf("start %s: %w", s.bin, err)
		}
		exited := make(chan struct{})
		go func() {
			cmd.Wait()
			close(exited)
		}()
		s.cmd, s.exited = cmd, exited

		if s.waitHealthy(exited, deadline) {
			return nil
		}
		s.stop()
		if time.Now().After(deadline) {
			return fmt.Errorf("server at %s did not become healthy within a minute", s.addr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitHealthy polls /healthz until the server answers. It reports false if
// the process exits first or the deadline passes.
func (s *serverProcess) waitHealthy(exited <-chan struct{}, deadline time.Time) bool {
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + s.addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		}
		select {
		case <-exited:
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
	return false
}

// kill sends SIGKILL: the process gets no chance to finish requests, roll
// back transactions or close connections. This is the "power cord" failure.
func (s *serverProcess) kill() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stop()
}

// stop kills the current process, if any. The caller holds s.mu.
func (s *serverProcess) stop() {
	if s.cmd == nil {
		return
	}
	s.cmd.Process.Kill()
	<-s.exited
	s.cmd = nil
}

// killLoop kills and restarts the server at random intervals around `every`
// until stop is closed. The server is running again when it returns.
func (s *serverProcess) killLoop(every time.Duration, stop <-chan struct{}) error {
	for {
		if !pause(every/2+rand.N(every), stop) {
			return nil
		}
		s.kill()
		s.kills.Add(1)
		time.Sleep(rand.N(200 * time.Millisecond)) // stay down for a moment
		if err := s.start(); err != nil {
			return err
		}
	}
}

// pause waits for d and reports true, or reports false as soon as stop is
// closed.
func pause(d time.Duration, stop <-chan struct{}) bool {
	select {
	case <-stop:
		return false
	case <-time.After(d):
		return true
	}
}

// --- 2. the network: Toxiproxy -------------------------------------------------

// network is a Toxiproxy instance with four proxies:
//
//	load generator ──► api ───────────────┐
//	               ──► api-lose-request ──┼──► ledger server ──► db ──► PostgreSQL
//	               ──► api-lose-response ─┘
//
// Toxiproxy works on TCP connections, not on HTTP requests, so "lose this one
// request" is done as "send this one request over a connection that loses
// it". The two extra API proxies carry a limit_data toxic of zero bytes,
// which closes the connection at the first byte that tries to pass:
//
//   - api-lose-request has it on the way to the server. The server never sees
//     the request.
//   - api-lose-response has it on the way back. The server handles the
//     request and commits; its answer is thrown away. The transfer happened,
//     but the client cannot know. This is the case idempotency exists for.
//
// Either way the client sees a broken connection and retries with the same
// Idempotency-Key. Which proxy an attempt goes through is decided by
// faultRouter.
//
// The db proxy is where the link between the server and PostgreSQL is slowed
// down (slowDatabaseLoop) and cut (cutDatabaseLoop).
//
// Toxiproxy runs inside the harness process, so a run needs nothing
// installed, and is driven through its HTTP API like a standalone
// toxiproxy-server would be.
type network struct {
	apiServer *http.Server // Toxiproxy's control API

	api, apiLoseRequest, apiLoseResponse *toxiclient.Proxy
	// Two handles on the db proxy, one per fault loop: the client library
	// keeps state in the handle, and the loops run concurrently.
	dbLink, dbToxics *toxiclient.Proxy

	dbCuts        atomic.Int64
	dbSlowPeriods atomic.Int64
}

// startNetwork starts Toxiproxy and creates the proxies. Every listener gets
// a free port chosen by the operating system.
func startNetwork(serverAddr, databaseAddr string, log io.Writer) (*network, error) {
	// Warnings and errors only: at the default level Toxiproxy writes a line
	// for every connection.
	logger := zerolog.New(log).Level(zerolog.WarnLevel).With().Timestamp().Logger()
	toxi := toxiproxy.NewServer(toxiproxy.NewMetricsContainer(nil), logger)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("toxiproxy api: %w", err)
	}
	n := &network{apiServer: &http.Server{Handler: toxi.Routes()}}
	go n.apiServer.Serve(listener)
	client := toxiclient.NewClient(listener.Addr().String())

	create := func(name, upstream string) (*toxiclient.Proxy, error) {
		proxy, err := client.CreateProxy(name, "127.0.0.1:0", upstream)
		if err != nil {
			return nil, fmt.Errorf("toxiproxy: create proxy %s: %w", name, err)
		}
		return proxy, nil
	}
	if n.api, err = create("api", serverAddr); err != nil {
		return nil, err
	}
	if n.apiLoseRequest, err = create("api-lose-request", serverAddr); err != nil {
		return nil, err
	}
	if n.apiLoseResponse, err = create("api-lose-response", serverAddr); err != nil {
		return nil, err
	}
	if n.dbLink, err = create("db", databaseAddr); err != nil {
		return nil, err
	}
	if n.dbToxics, err = client.Proxy("db"); err != nil {
		return nil, fmt.Errorf("toxiproxy: %w", err)
	}

	nothingPasses := toxiclient.Attributes{"bytes": 0}
	if _, err := n.apiLoseRequest.AddToxic("lose-request", "limit_data", "upstream", 1, nothingPasses); err != nil {
		return nil, fmt.Errorf("toxiproxy: %w", err)
	}
	if _, err := n.apiLoseResponse.AddToxic("lose-response", "limit_data", "downstream", 1, nothingPasses); err != nil {
		return nil, fmt.Errorf("toxiproxy: %w", err)
	}
	return n, nil
}

// close removes the proxies, which closes every connection through them, and
// stops the control API.
func (n *network) close() {
	for _, proxy := range []*toxiclient.Proxy{n.api, n.apiLoseRequest, n.apiLoseResponse, n.dbLink} {
		if proxy != nil {
			proxy.Delete()
		}
	}
	n.apiServer.Close()
}

// cutDatabaseLoop takes the link between the server and PostgreSQL down at
// random intervals around `every`, for `duration` each time. Every open
// connection is closed without a word from the database, and new ones are
// refused until the link is back. Unlike pg_terminate_backend this hits all
// connections at once and can hit a COMMIT on the wire, whose outcome the
// server then cannot know. The link is up again when the loop returns.
func (n *network) cutDatabaseLoop(every, duration time.Duration, stop <-chan struct{}) error {
	for {
		if !pause(every/2+rand.N(every), stop) {
			return nil
		}
		if err := n.dbLink.Disable(); err != nil {
			return fmt.Errorf("toxiproxy: cut the database link: %w", err)
		}
		n.dbCuts.Add(1)
		time.Sleep(duration)
		if err := n.dbLink.Enable(); err != nil {
			return fmt.Errorf("toxiproxy: restore the database link: %w", err)
		}
	}
}

// slowDatabaseLoop adds `latency` (plus or minus half of it) to everything
// PostgreSQL sends back, at random intervals around `every`, for `duration`
// each time. A transfer is several round trips, so its row locks are held
// that much longer, requests behind it queue up, and clients give up and
// retry while their first attempt is still running. The link is back to
// normal when the loop returns.
func (n *network) slowDatabaseLoop(every, duration, latency time.Duration, stop <-chan struct{}) error {
	attributes := toxiclient.Attributes{
		"latency": latency.Milliseconds(),
		"jitter":  latency.Milliseconds() / 2,
	}
	for {
		if !pause(every/2+rand.N(every), stop) {
			return nil
		}
		if _, err := n.dbToxics.AddToxic("slow", "latency", "downstream", 1, attributes); err != nil {
			return fmt.Errorf("toxiproxy: slow the database link down: %w", err)
		}
		n.dbSlowPeriods.Add(1)
		time.Sleep(duration)
		if err := n.dbToxics.RemoveToxic("slow"); err != nil {
			return fmt.Errorf("toxiproxy: restore the database link's speed: %w", err)
		}
	}
}

// faultRouter is the load generator's http.RoundTripper. For each attempt it
// decides whether the request travels through the clean proxy or through one
// of the two that lose it. The workload above it sees a broken connection and
// cannot tell it from any other network error.
type faultRouter struct {
	apiAddr, loseRequestAddr, loseResponseAddr string
	loseRequest, loseResponse                  float64 // probabilities per attempt

	// pooled keeps connections open between requests. once does not: a
	// connection through a lossy proxy is dead after one request anyway.
	pooled, once http.RoundTripper

	requestsDropped  atomic.Int64
	responsesDropped atomic.Int64
	// answered counts attempts sent through a lossy proxy that got an answer
	// all the same. It must stay zero, or the fault injection does not work.
	answered atomic.Int64
}

func (r *faultRouter) RoundTrip(req *http.Request) (*http.Response, error) {
	addr, transport, lossy := r.apiAddr, r.pooled, false
	switch p := rand.Float64(); {
	case p < r.loseRequest:
		addr, transport, lossy = r.loseRequestAddr, r.once, true
		r.requestsDropped.Add(1)
	case p < r.loseRequest+r.loseResponse:
		addr, transport, lossy = r.loseResponseAddr, r.once, true
		r.responsesDropped.Add(1)
	}

	out := req.Clone(req.Context()) // a RoundTripper must not modify the request it is given
	out.URL.Host = addr
	resp, err := transport.RoundTrip(out)
	if lossy && err == nil {
		r.answered.Add(1)
	}
	return resp, err
}

// --- 3. database disconnects -------------------------------------------------

// terminateDBConnections asks PostgreSQL to close about half of the ledger
// server's connections, whatever they are doing. An open transaction on a
// terminated connection is rolled back by the database.
func terminateDBConnections(ctx context.Context, admin *pgxpool.Pool, applicationName string) (int64, error) {
	var terminated int64
	err := admin.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE pg_terminate_backend(pid))
		FROM pg_stat_activity
		WHERE application_name = $1
		  AND pid <> pg_backend_pid()
		  AND random() < 0.5`, applicationName,
	).Scan(&terminated)
	return terminated, err
}

func dbKillLoop(admin *pgxpool.Pool, applicationName string, every time.Duration, stop <-chan struct{}, terminated *atomic.Int64) {
	for {
		if !pause(every/2+rand.N(every), stop) {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		n, err := terminateDBConnections(ctx, admin, applicationName)
		cancel()
		if err == nil {
			terminated.Add(n)
		}
	}
}
