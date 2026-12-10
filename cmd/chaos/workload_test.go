package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// An operation that needed retries has two latencies: the last attempt's, and
// what the client waited from its first attempt. The report must not pass the
// first off as the second. A 500 on the way is retried like any failure but
// counted, so that it can fail the run.
func TestSendMeasuresTheWholeWaitAndCountsInternalErrors(t *testing.T) {
	const slowAttempt = 30 * time.Millisecond
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch calls.Add(1) {
		case 1:
			time.Sleep(slowAttempt)
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"error":{"code":"lock_timeout"}}`))
		case 2:
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error":{"code":"internal_error"}}`))
		default:
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte(`{"id":"txn_1"}`))
		}
	}))
	defer server.Close()

	w := &workload{cfg: config{Timeout: 2 * time.Second}, baseURL: server.URL, client: server.Client()}
	ans, err := w.send("/transfers", "key-1", []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}

	if ans.status != http.StatusCreated || ans.attempts != 3 {
		t.Fatalf("status %d after %d attempts, want 201 after 3", ans.status, ans.attempts)
	}
	// The first attempt alone took slowAttempt, and two pauses followed it.
	if ans.endToEnd < slowAttempt {
		t.Errorf("end to end = %s, want at least the %s of the first attempt", ans.endToEnd, slowAttempt)
	}
	if ans.latency >= slowAttempt {
		t.Errorf("last attempt = %s, want less than the %s the first one took", ans.latency, slowAttempt)
	}
	if ans.endToEnd <= ans.latency {
		t.Errorf("end to end (%s) must be longer than the last attempt (%s)", ans.endToEnd, ans.latency)
	}
	if got := w.internalErrors.Load(); got != 1 {
		t.Errorf("internal errors = %d, want 1", got)
	}
	if got := w.retryableStatus.Load(); got != 2 {
		t.Errorf("retried answers = %d, want 2", got)
	}
}

// A run in which the server answered 500 has failed, whatever the ledger
// looks like afterwards.
func TestInternalErrorFailsTheRun(t *testing.T) {
	var r report
	r.Verification.Reconciliation.OK = true
	r.Verification.AccountsChecked = 2
	if !r.correct(2) {
		t.Fatal("a clean report must count as correct")
	}
	r.Violations.InternalErrors = 1
	if r.correct(2) {
		t.Error("a report with an internal error must not count as correct")
	}
}
