package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// This file contains the three fault injectors:
//
//	serverProcess  kills the ledger server with SIGKILL and restarts it
//	faultProxy     sits between the load generator and the server and drops
//	               requests and responses
//	terminateDBConnections  makes PostgreSQL close the server's connections

// --- 1. process kills --------------------------------------------------------

// serverProcess runs the ledger server binary as a child process so that it
// can be killed at arbitrary moments.
type serverProcess struct {
	bin     string
	env     []string
	addr    string // host:port the server listens on
	logFile *os.File

	mu    sync.Mutex
	cmd   *exec.Cmd
	kills atomic.Int64
}

func (s *serverProcess) start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	cmd := exec.Command(s.bin)
	cmd.Env = s.env
	cmd.Stdout = s.logFile
	cmd.Stderr = s.logFile
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", s.bin, err)
	}
	s.cmd = cmd
	return s.waitHealthy(30 * time.Second)
}

// waitHealthy polls /healthz until the server answers.
func (s *serverProcess) waitHealthy(timeout time.Duration) error {
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + s.addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("server at %s did not become healthy within %s", s.addr, timeout)
}

// kill sends SIGKILL: the process gets no chance to finish requests, roll
// back transactions or close connections. This is the "power cord" failure.
func (s *serverProcess) kill() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd == nil {
		return
	}
	s.cmd.Process.Kill()
	s.cmd.Wait()
	s.cmd = nil
}

// killLoop kills and restarts the server at random intervals around `every`
// until stop is closed. The server is running again when it returns.
func (s *serverProcess) killLoop(every time.Duration, stop <-chan struct{}) error {
	for {
		wait := every/2 + rand.N(every)
		select {
		case <-stop:
			return nil
		case <-time.After(wait):
		}
		s.kill()
		s.kills.Add(1)
		time.Sleep(rand.N(200 * time.Millisecond)) // stay down for a moment
		if err := s.start(); err != nil {
			return err
		}
	}
}

// --- 2. dropped requests and responses ---------------------------------------

// faultProxy is an HTTP proxy in front of the server. For each request it may:
//
//   - drop the request: close the client's connection without forwarding.
//     The server never sees it.
//   - drop the response: forward the request, wait for the server to finish,
//     then close the client's connection without answering. The transfer
//     happened, but the client cannot know. This is the case idempotency
//     exists for.
//
// Either way the client sees a broken connection and retries with the same
// Idempotency-Key.
type faultProxy struct {
	target       string // host:port of the real server
	upstream     *http.Client
	dropRequest  float64
	dropResponse float64

	enabled          atomic.Bool
	requestsDropped  atomic.Int64
	responsesDropped atomic.Int64
	upstreamErrors   atomic.Int64
}

func (p *faultProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler)
	}

	inject := p.enabled.Load()
	if inject && rand.Float64() < p.dropRequest {
		p.requestsDropped.Add(1)
		panic(http.ErrAbortHandler) // net/http closes the connection silently
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+p.target+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	req.Header = r.Header.Clone()
	resp, err := p.upstream.Do(req)
	if err != nil {
		// The server is down (killed) or the client gave up.
		p.upstreamErrors.Add(1)
		panic(http.ErrAbortHandler)
	}
	respBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		p.upstreamErrors.Add(1)
		panic(http.ErrAbortHandler)
	}

	if inject && rand.Float64() < p.dropResponse {
		p.responsesDropped.Add(1)
		panic(http.ErrAbortHandler)
	}

	for name, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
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
		wait := every/2 + rand.N(every)
		select {
		case <-stop:
			return
		case <-time.After(wait):
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		n, err := terminateDBConnections(ctx, admin, applicationName)
		cancel()
		if err == nil {
			terminated.Add(n)
		}
	}
}
