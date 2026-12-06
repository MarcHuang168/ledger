package main

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The two lossy proxies must lose exactly what their names say. The backend
// counts the requests it handles: a lost request must never reach it, a lost
// response must come from a request it handled to the end.
func TestLostRequestsAndLostResponses(t *testing.T) {
	var handled atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		handled.Add(1)
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"id":"txn_1"}`)
	}))
	defer backend.Close()

	proxies, err := startNetwork(backend.Listener.Addr().String(), "127.0.0.1:1", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer proxies.close()

	const attempts = 20
	for _, tc := range []struct {
		name                      string
		loseRequest, loseResponse float64
		wantAnswered, wantHandled int64
	}{
		{"clean", 0, 0, attempts, attempts},
		{"request lost before the server sees it", 1, 0, 0, 0},
		{"response lost after the server handled the request", 0, 1, 0, attempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &faultRouter{
				apiAddr:          proxies.api.Listen,
				loseRequestAddr:  proxies.apiLoseRequest.Listen,
				loseResponseAddr: proxies.apiLoseResponse.Listen,
				loseRequest:      tc.loseRequest,
				loseResponse:     tc.loseResponse,
				pooled:           &http.Transport{},
				once:             &http.Transport{DisableKeepAlives: true},
			}
			client := &http.Client{Transport: router, Timeout: 5 * time.Second}
			handled.Store(0)

			var answered int64
			for i := 0; i < attempts; i++ {
				resp, err := client.Post("http://"+proxies.api.Listen+"/transfers", "application/json", strings.NewReader(`{"amount":1}`))
				if err != nil {
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusCreated || string(body) != `{"id":"txn_1"}` {
					t.Fatalf("answer changed on the way: %d %s", resp.StatusCode, body)
				}
				answered++
			}
			// A request the proxy forwarded late would still arrive now.
			time.Sleep(100 * time.Millisecond)

			if answered != tc.wantAnswered {
				t.Errorf("client got %d answers, want %d", answered, tc.wantAnswered)
			}
			if got := handled.Load(); got != tc.wantHandled {
				t.Errorf("server handled %d requests, want %d", got, tc.wantHandled)
			}
			if got, want := router.requestsDropped.Load(), int64(tc.loseRequest*attempts); got != want {
				t.Errorf("requestsDropped = %d, want %d", got, want)
			}
			if got, want := router.responsesDropped.Load(), int64(tc.loseResponse*attempts); got != want {
				t.Errorf("responsesDropped = %d, want %d", got, want)
			}
			if got := router.answered.Load(); got != 0 {
				t.Errorf("%d requests through a lossy proxy were answered", got)
			}
		})
	}
}

// echoServer stands in for PostgreSQL: it sends every line back.
func echoServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				io.Copy(conn, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

// roundTrip sends one line through addr and waits for it to come back. With
// conn == nil it opens a new connection first.
func roundTrip(addr string, conn net.Conn) (net.Conn, time.Duration, error) {
	var err error
	if conn == nil {
		if conn, err = net.DialTimeout("tcp", addr, time.Second); err != nil {
			return nil, 0, err
		}
	}
	start := time.Now()
	conn.SetDeadline(start.Add(2 * time.Second))
	if _, err = io.WriteString(conn, "ping\n"); err == nil {
		_, err = bufio.NewReader(conn).ReadString('\n')
	}
	if err != nil {
		conn.Close()
		return nil, 0, err
	}
	return conn, time.Since(start), nil
}

func TestSlowDatabaseLink(t *testing.T) {
	proxies, err := startNetwork("127.0.0.1:1", echoServer(t), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer proxies.close()
	addr := proxies.dbLink.Listen

	conn, normal, err := roundTrip(addr, nil)
	if err != nil {
		t.Fatalf("round trip through the proxy: %v", err)
	}
	if normal > 50*time.Millisecond {
		t.Fatalf("round trip without a fault took %s", normal)
	}

	// 100 ms +/- 50 ms on every answer, on the connection that is already open.
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- proxies.slowDatabaseLoop(20*time.Millisecond, 400*time.Millisecond, 100*time.Millisecond, stop)
	}()

	slowest := time.Duration(0)
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline) && slowest < 50*time.Millisecond; {
		var took time.Duration
		if conn, took, err = roundTrip(addr, conn); err != nil {
			t.Fatalf("round trip during a slow period: %v", err)
		}
		slowest = max(slowest, took)
	}
	if slowest < 50*time.Millisecond {
		t.Errorf("slowest round trip was %s: the link was never slowed down", slowest)
	}

	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if proxies.dbSlowPeriods.Load() == 0 {
		t.Error("no slow period was counted")
	}
	if _, after, err := roundTrip(addr, conn); err != nil || after > 50*time.Millisecond {
		t.Errorf("after the loop ended a round trip took %s (error: %v): the link is not back to normal", after, err)
	}
}

func TestCutDatabaseLink(t *testing.T) {
	proxies, err := startNetwork("127.0.0.1:1", echoServer(t), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer proxies.close()
	addr := proxies.dbLink.Listen

	conn, _, err := roundTrip(addr, nil)
	if err != nil {
		t.Fatalf("round trip through the proxy: %v", err)
	}

	stop, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- proxies.cutDatabaseLoop(20*time.Millisecond, 300*time.Millisecond, stop) }()

	// The open connection must break, and while the link is down a new one
	// must not get through either.
	brokeOpen, refusedNew := false, false
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline) && !(brokeOpen && refusedNew); {
		if !brokeOpen {
			if conn, _, err = roundTrip(addr, conn); err != nil {
				brokeOpen = true
			}
			continue
		}
		if fresh, _, err := roundTrip(addr, nil); err != nil {
			refusedNew = true
		} else {
			fresh.Close()
		}
	}
	if !brokeOpen {
		t.Error("the open connection survived every cut")
	}
	if !refusedNew {
		t.Error("new connections got through while the link was cut")
	}

	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if proxies.dbCuts.Load() == 0 {
		t.Error("no cut was counted")
	}
	if _, _, err := roundTrip(addr, nil); err != nil {
		t.Errorf("after the loop ended the link is still down: %v", err)
	}
}
