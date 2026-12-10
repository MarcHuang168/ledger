package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// The load generator.
//
// Each logical operation has one Idempotency-Key and is sent again and again,
// through every fault, until the server gives a definitive answer: 201
// (done) or a business refusal. Only then is it applied to the generator's
// own model of the balances. At the end the model and the database must agree
// to the cent.

// opDeadline bounds how long one logical operation may keep retrying.
const opDeadline = 3 * time.Minute

type transferRequest struct {
	FromAccountID string `json:"from_account_id"`
	ToAccountID   string `json:"to_account_id"`
	Amount        int64  `json:"amount"`
	Currency      string `json:"currency"`
	Description   string `json:"description"`
}

// answer is a definitive response from the server.
type answer struct {
	status   int
	code     string // error.code for refusals, "" on success
	body     []byte
	attempts int
	// latency is the time the answering attempt took: how fast the server is
	// when it does answer. endToEnd is what the client waited for the
	// operation: from the first attempt until the answer, with every failed
	// attempt and every pause before a retry in between. Without faults the
	// two are the same.
	latency  time.Duration
	endToEnd time.Duration
}

type workload struct {
	cfg     config
	runID   string
	baseURL string // the server, or with faults the clean proxy in front of it
	client  *http.Client
	data    dataset

	customerZipf *zipf // marketplace only
	merchantZipf *zipf

	// expected[i] is the balance account i must have at the end: its balance
	// when the run started plus every change the server acknowledged.
	expected []atomic.Int64

	next atomic.Int64 // next operation index to hand out

	succeeded       atomic.Int64
	refused         atomic.Int64 // insufficient_funds
	byKind          [kindCount]atomic.Int64
	attempts        atomic.Int64
	networkErrors   atomic.Int64 // broken connections and client timeouts
	clientTimeouts  atomic.Int64 // the client gave up waiting; the server may still be working on the request
	retryableStatus atomic.Int64 // 409 / 5xx answers that led to a retry
	duplicateGroups atomic.Int64
	reuseProbes     atomic.Int64
	reads           atomic.Int64
	readErrors      atomic.Int64

	// Violations: each of these must be zero for the run to pass.
	mismatchedReplies atomic.Int64 // duplicates of one request got different answers
	reuseAccepted     atomic.Int64 // a reused key with a different body was not refused
	unexpected        atomic.Int64 // answers the workload cannot explain
	unresolved        atomic.Int64 // operations that never got a definitive answer
	// internalErrors counts 500 answers. The server reserves 500 for its own
	// bugs; an outage it can name is a 503. The client retries a 500 like any
	// other failure, so without this count a bug that only shows under load
	// would disappear into the retries.
	internalErrors atomic.Int64

	mu            sync.Mutex
	latencies     []time.Duration // of the answering attempt, per operation
	endToEnd      []time.Duration // from the first attempt to the answer, per operation
	readLatencies []time.Duration
	problems      []string // first few violation descriptions, for the report
}

func (w *workload) note(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.problems) < 20 {
		w.problems = append(w.problems, fmt.Sprintf(format, args...))
	}
}

// run starts the workers and blocks until every operation is resolved.
func (w *workload) run() {
	w.latencies = make([]time.Duration, 0, w.cfg.Transfers)
	w.endToEnd = make([]time.Duration, 0, w.cfg.Transfers)
	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Workers; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(w.cfg.Seed, uint64(worker)))
			state := &workerState{}
			writes := make([]time.Duration, 0, 1024)
			waits := make([]time.Duration, 0, 1024)
			var reads []time.Duration
			for {
				index := w.next.Add(1) - 1
				if index >= int64(w.cfg.Transfers) {
					break
				}
				if ans, ok := w.execute(rng, state, index); ok {
					writes = append(writes, ans.latency)
					waits = append(waits, ans.endToEnd)
				}
				for i := 0; i < w.cfg.ReadsPerWrite; i++ {
					if latency, ok := w.read(rng); ok {
						reads = append(reads, latency)
					}
				}
			}
			w.mu.Lock()
			w.latencies = append(w.latencies, writes...)
			w.endToEnd = append(w.endToEnd, waits...)
			w.readLatencies = append(w.readLatencies, reads...)
			w.mu.Unlock()
		}(i)
	}
	wg.Wait()
}

// execute performs one logical operation and returns its definitive answer.
func (w *workload) execute(rng *rand.Rand, state *workerState, index int64) (answer, bool) {
	key := fmt.Sprintf("chaos-%s-t-%d", w.runID, index)
	op := w.generate(rng, state, key)

	var ans answer
	var err error
	if rng.Float64() < w.cfg.Duplicate {
		ans, err = w.sendDuplicates(op.path, key, op.body, 3)
	} else {
		ans, err = w.send(op.path, key, op.body)
	}
	if err != nil {
		w.unresolved.Add(1)
		w.note("%s: %v", key, err)
		return answer{}, false
	}

	switch {
	case ans.status == http.StatusCreated && !op.mustFail:
		w.succeeded.Add(1)
		w.byKind[op.kind].Add(1)
		for _, d := range op.deltas {
			w.expected[d.account].Add(d.amount)
		}
		if op.kind == kindPayment {
			var created struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(ans.body, &created) == nil && created.ID != "" {
				state.remember(paid{txnID: created.ID, deltas: op.deltas}, rng)
			}
		}
	case ans.status == http.StatusUnprocessableEntity && ans.code == "insufficient_funds":
		// The intended answer to an overdraft probe. It can also happen to a
		// normal operation if an account ran dry; either way nothing moved.
		w.refused.Add(1)
	default:
		w.unexpected.Add(1)
		w.note("%s: unexpected answer %d %s", key, ans.status, clip(ans.body))
		return answer{}, false
	}

	// Occasionally reuse the key for a different request. The server must
	// refuse rather than replay or, worse, execute.
	if op.altered != nil && rng.Float64() < w.cfg.Reuse {
		w.reuseProbes.Add(1)
		probe, err := w.send(op.path, key, op.altered)
		if err != nil {
			w.unresolved.Add(1)
			w.note("reuse probe %s: %v", key, err)
		} else if probe.status != http.StatusUnprocessableEntity || probe.code != "idempotency_key_reuse" {
			w.reuseAccepted.Add(1)
			w.note("reuse probe %s: got %d %s, want 422 idempotency_key_reuse", key, probe.status, clip(probe.body))
		}
	}
	return ans, true
}

// read sends one read request the way an app would between payments: mostly
// balance checks, sometimes a page of the statement. Reads are not retried,
// and a read that fails because the server was down does not affect the
// verdict; they are there to put realistic load on the same tables the writes
// use. A read answered with 500 does count against the run, like a write.
func (w *workload) read(rng *rand.Rand) (time.Duration, bool) {
	var account int
	if rng.Float64() < 0.7 {
		account = w.customerZipf.next(rng)
	} else {
		account = w.data.merchant(w.merchantZipf.next(rng))
	}
	path := "/accounts/" + w.data.id(account) + "/balance"
	if rng.Float64() < 0.4 {
		path = "/accounts/" + w.data.id(account) + "/entries?limit=20"
	}

	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.baseURL+path, nil)
	if err != nil {
		return 0, false
	}
	start := time.Now()
	resp, err := w.client.Do(req)
	if err != nil {
		w.readErrors.Add(1)
		return 0, false
	}
	respBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		if err == nil && resp.StatusCode == http.StatusInternalServerError {
			w.internalErrors.Add(1)
			w.note("GET %s: 500 %s", path, clip(respBody))
		}
		w.readErrors.Add(1)
		return 0, false
	}
	w.reads.Add(1)
	return time.Since(start), true
}

// sendDuplicates sends the same request `copies` times concurrently, like a
// client whose retry timer fires while the first attempt is still in flight.
// Every copy must end up with the same answer.
func (w *workload) sendDuplicates(path, key string, body []byte, copies int) (answer, error) {
	w.duplicateGroups.Add(1)
	answers := make([]answer, copies)
	errs := make([]error, copies)
	var wg sync.WaitGroup
	for i := 0; i < copies; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			answers[i], errs[i] = w.send(path, key, body)
		}(i)
	}
	wg.Wait()

	if err := errors.Join(errs...); err != nil {
		return answer{}, err
	}
	for i := 1; i < copies; i++ {
		if answers[i].status != answers[0].status || !bytes.Equal(answers[i].body, answers[0].body) {
			w.mismatchedReplies.Add(1)
			w.note("duplicates of %s got different answers: %d %s vs %d %s",
				key, answers[0].status, clip(answers[0].body), answers[i].status, clip(answers[i].body))
			break
		}
	}
	return answers[0], nil
}

// send posts one request and retries until the answer is definitive.
func (w *workload) send(path, key string, body []byte) (answer, error) {
	begin := time.Now()
	deadline := begin.Add(opDeadline)
	backoff := 5 * time.Millisecond

	for attempt := 1; ; attempt++ {
		w.attempts.Add(1)
		start := time.Now()
		status, respBody, err := w.post(path, key, body)
		latency := time.Since(start)

		if err != nil {
			w.networkErrors.Add(1)
			if errors.Is(err, context.DeadlineExceeded) {
				w.clientTimeouts.Add(1)
			}
		} else {
			var parsed struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			json.Unmarshal(respBody, &parsed)
			code := parsed.Error.Code

			switch {
			case status == http.StatusCreated,
				status == http.StatusBadRequest,
				status == http.StatusNotFound,
				status == http.StatusUnprocessableEntity,
				status == http.StatusConflict && code != "idempotency_key_in_use":
				return answer{
					status: status, code: code, body: respBody, attempts: attempt,
					latency: latency, endToEnd: time.Since(begin),
				}, nil
			default:
				// 409 key in use, 503 busy or timed out, 500: try again.
				w.retryableStatus.Add(1)
				if status == http.StatusInternalServerError {
					w.internalErrors.Add(1)
					w.note("POST %s %s: 500 %s", path, key, clip(respBody))
				}
			}
		}

		if time.Now().After(deadline) {
			return answer{}, fmt.Errorf("no definitive answer after %d attempts in %s", attempt, opDeadline)
		}
		time.Sleep(backoff + rand.N(backoff))
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
	}
}

func (w *workload) post(path, key string, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, respBody, nil
}

// clip shortens a response body for violation messages.
func clip(body []byte) string {
	const max = 120
	if len(body) <= max {
		return string(body)
	}
	return string(body[:max]) + "..."
}
