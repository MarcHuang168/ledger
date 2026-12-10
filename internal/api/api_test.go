package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MarcHuang168/ledger/internal/api"
	"github.com/MarcHuang168/ledger/internal/idem"
	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/testdb"
)

// client talks to a test server over real HTTP.
type client struct {
	t    *testing.T
	base string
}

func newClient(t *testing.T) *client {
	t.Helper()
	return newClientWithTimeouts(t, 10*time.Second, 10*time.Second)
}

func newClientWithTimeouts(t *testing.T, request, reconciliation time.Duration) *client {
	t.Helper()
	db := testdb.New(t)
	server := &api.Server{
		DB:             db,
		Idem:           &idem.Store{DB: db, TTL: time.Hour, LockTimeout: 3 * time.Second},
		Log:            slog.New(slog.NewTextHandler(testLog{t}, nil)),
		RequestTimeout: request,
		ReconTimeout:   reconciliation,
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return &client{t: t, base: ts.URL}
}

// testLog sends the server's log to the test output, so that when a request
// fails with a 500 the reason is printed next to the failing assertion.
type testLog struct{ t *testing.T }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log("server log: " + strings.TrimSpace(string(p)))
	return len(p), nil
}

type response struct {
	status   int
	replayed bool
	body     []byte
}

// errorCode returns the "error.code" field of an error response.
func (r response) errorCode() string {
	var e struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	json.Unmarshal(r.body, &e)
	return e.Error.Code
}

func (c *client) do(method, path, key, body string) response {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, bytes.NewReader([]byte(body)))
	if err != nil {
		c.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return response{status: resp.StatusCode, replayed: resp.Header.Get("Idempotent-Replayed") == "true", body: data}
}

func (c *client) post(path, key, body string) response { return c.do(http.MethodPost, path, key, body) }
func (c *client) get(path string) response             { return c.do(http.MethodGet, path, "", "") }

func (c *client) createAccount(allowNegative bool) string {
	c.t.Helper()
	r := c.post("/accounts", "", fmt.Sprintf(`{"currency":"USD","allow_negative":%t}`, allowNegative))
	if r.status != http.StatusCreated {
		c.t.Fatalf("create account: status %d: %s", r.status, r.body)
	}
	var account ledger.Account
	if err := json.Unmarshal(r.body, &account); err != nil {
		c.t.Fatal(err)
	}
	return account.ID
}

func transferBody(from, to string, amount int64) string {
	return fmt.Sprintf(`{"from_account_id":%q,"to_account_id":%q,"amount":%d,"currency":"USD"}`, from, to, amount)
}

func (c *client) balance(id string) int64 {
	c.t.Helper()
	r := c.get("/accounts/" + id + "/balance")
	if r.status != http.StatusOK {
		c.t.Fatalf("get balance: status %d: %s", r.status, r.body)
	}
	var b struct {
		Balance int64 `json:"balance"`
	}
	if err := json.Unmarshal(r.body, &b); err != nil {
		c.t.Fatal(err)
	}
	return b.Balance
}

func TestTransferAndRetry(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)

	first := c.post("/transfers", "key-1", transferBody(world, alice, 1000))
	if first.status != http.StatusCreated || first.replayed {
		t.Fatalf("first response: status %d replayed %t: %s", first.status, first.replayed, first.body)
	}

	retry := c.post("/transfers", "key-1", transferBody(world, alice, 1000))
	if retry.status != http.StatusCreated || !retry.replayed {
		t.Fatalf("retry: status %d replayed %t, want a replayed 201", retry.status, retry.replayed)
	}
	if !bytes.Equal(first.body, retry.body) {
		t.Errorf("retry body differs from the first response:\n first: %s\n retry: %s", first.body, retry.body)
	}

	// The same request with different whitespace and field order is still the
	// same request.
	reordered := fmt.Sprintf(`{ "currency": "USD", "amount": 1000, "to_account_id": %q, "from_account_id": %q }`, alice, world)
	if r := c.post("/transfers", "key-1", reordered); r.status != http.StatusCreated || !r.replayed {
		t.Errorf("reordered retry: status %d replayed %t, want a replayed 201", r.status, r.replayed)
	}

	if got := c.balance(alice); got != 1000 {
		t.Errorf("alice balance = %d after three identical requests, want 1000", got)
	}
}

func TestTransferRequiresIdempotencyKey(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)

	r := c.post("/transfers", "", transferBody(world, alice, 1000))
	if r.status != http.StatusBadRequest || r.errorCode() != "idempotency_key_required" {
		t.Fatalf("status %d code %q, want 400 idempotency_key_required", r.status, r.errorCode())
	}
	if got := c.balance(alice); got != 0 {
		t.Errorf("alice balance = %d, want 0", got)
	}
}

func TestKeyReuseWithDifferentBodyIsRefused(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)
	c.post("/transfers", "key-1", transferBody(world, alice, 1000))

	r := c.post("/transfers", "key-1", transferBody(world, alice, 999))
	if r.status != http.StatusUnprocessableEntity || r.errorCode() != "idempotency_key_reuse" {
		t.Fatalf("status %d code %q, want 422 idempotency_key_reuse", r.status, r.errorCode())
	}
	if got := c.balance(alice); got != 1000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
}

// Stripe semantics: the first outcome for a key is final, even a failure. A
// client that wants to try again after topping up must use a new key.
func TestRefusalIsReplayedEvenAfterItWouldSucceed(t *testing.T) {
	c := newClient(t)
	world, alice, bob := c.createAccount(true), c.createAccount(false), c.createAccount(false)

	first := c.post("/transfers", "pay-bob", transferBody(alice, bob, 300))
	if first.status != http.StatusUnprocessableEntity || first.errorCode() != "insufficient_funds" {
		t.Fatalf("status %d code %q, want 422 insufficient_funds", first.status, first.errorCode())
	}

	c.post("/transfers", "fund-alice", transferBody(world, alice, 1000))

	retry := c.post("/transfers", "pay-bob", transferBody(alice, bob, 300))
	if retry.status != http.StatusUnprocessableEntity || !retry.replayed || !bytes.Equal(first.body, retry.body) {
		t.Fatalf("retry: status %d replayed %t: %s; want the stored 422", retry.status, retry.replayed, retry.body)
	}
	if got := c.balance(bob); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}

	if r := c.post("/transfers", "pay-bob-2", transferBody(alice, bob, 300)); r.status != http.StatusCreated {
		t.Errorf("new key: status %d, want 201", r.status)
	}
}

// 30 copies of one payment request are sent at the same moment, as a client
// with an aggressive retry policy might. Money moves once.
func TestConcurrentDuplicateRequestsChargeOnce(t *testing.T) {
	c := newClient(t)
	world, alice, bob := c.createAccount(true), c.createAccount(false), c.createAccount(false)
	c.post("/transfers", "fund", transferBody(world, alice, 1000))

	const duplicates = 30
	responses := make([]response, duplicates)
	var wg sync.WaitGroup
	for i := range responses {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			responses[i] = c.post("/transfers", "pay-once", transferBody(alice, bob, 100))
		}(i)
	}
	wg.Wait()

	fresh := 0
	for i, r := range responses {
		if r.status != http.StatusCreated {
			t.Errorf("response %d: status %d: %s", i, r.status, r.body)
		}
		if !bytes.Equal(r.body, responses[0].body) {
			t.Errorf("response %d differs from response 0", i)
		}
		if !r.replayed {
			fresh++
		}
	}
	if fresh != 1 {
		t.Errorf("%d responses were not replays, want exactly 1", fresh)
	}
	if a, b := c.balance(alice), c.balance(bob); a != 900 || b != 100 {
		t.Errorf("balances alice=%d bob=%d, want 900 and 100", a, b)
	}
}

// A payment with a fee: one debit, two credits, one transaction.
func TestPostTransactionWithThreeEntries(t *testing.T) {
	c := newClient(t)
	world, customer, merchant, fees := c.createAccount(true), c.createAccount(false), c.createAccount(false), c.createAccount(false)
	c.post("/transfers", "fund", transferBody(world, customer, 1000))

	body := fmt.Sprintf(`{"description":"order 42","entries":[
		{"account_id":%q,"amount":-1000},
		{"account_id":%q,"amount":941},
		{"account_id":%q,"amount":59}]}`, customer, merchant, fees)

	first := c.post("/transactions", "pay-42", body)
	if first.status != http.StatusCreated {
		t.Fatalf("status %d: %s", first.status, first.body)
	}
	if retry := c.post("/transactions", "pay-42", body); retry.status != http.StatusCreated || !retry.replayed {
		t.Errorf("retry: status %d replayed %t, want a replayed 201", retry.status, retry.replayed)
	}
	if cu, m, f := c.balance(customer), c.balance(merchant), c.balance(fees); cu != 0 || m != 941 || f != 59 {
		t.Errorf("balances customer=%d merchant=%d fees=%d, want 0/941/59", cu, m, f)
	}

	unbalanced := fmt.Sprintf(`{"entries":[{"account_id":%q,"amount":-10},{"account_id":%q,"amount":9}]}`, merchant, fees)
	if r := c.post("/transactions", "bad-1", unbalanced); r.status != http.StatusBadRequest || r.errorCode() != "invalid_request" {
		t.Errorf("unbalanced: status %d code %q, want 400 invalid_request", r.status, r.errorCode())
	}
	if r := c.post("/transactions", "", body); r.status != http.StatusBadRequest || r.errorCode() != "idempotency_key_required" {
		t.Errorf("no key: status %d code %q, want 400 idempotency_key_required", r.status, r.errorCode())
	}
}

func TestReverseEndpoint(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)

	var txn ledger.Transaction
	json.Unmarshal(c.post("/transfers", "fund", transferBody(world, alice, 1000)).body, &txn)

	reversed := c.post("/transactions/"+txn.ID+"/reverse", "undo", "")
	if reversed.status != http.StatusCreated {
		t.Fatalf("reverse: status %d: %s", reversed.status, reversed.body)
	}
	if got := c.balance(alice); got != 0 {
		t.Errorf("alice balance = %d after reversal, want 0", got)
	}

	if r := c.post("/transactions/"+txn.ID+"/reverse", "undo", ""); r.status != http.StatusCreated || !r.replayed {
		t.Errorf("retry of the reversal: status %d replayed %t, want a replayed 201", r.status, r.replayed)
	}
	if r := c.post("/transactions/"+txn.ID+"/reverse", "undo-again", ""); r.status != http.StatusConflict || r.errorCode() != "already_reversed" {
		t.Errorf("second reversal: status %d code %q, want 409 already_reversed", r.status, r.errorCode())
	}
	if r := c.post("/transactions/txn_missing/reverse", "undo-missing", ""); r.status != http.StatusNotFound {
		t.Errorf("unknown transaction: status %d, want 404", r.status)
	}
	if r := c.post("/transactions/"+txn.ID+"/reverse", "", ""); r.status != http.StatusBadRequest {
		t.Errorf("reversal without key: status %d, want 400", r.status)
	}
	if got := c.balance(alice); got != 0 {
		t.Errorf("alice balance = %d, want 0", got)
	}
}

func TestEntriesPagination(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)
	for i := 1; i <= 5; i++ {
		c.post("/transfers", fmt.Sprintf("fund-%d", i), transferBody(world, alice, int64(i)))
	}

	type page struct {
		Data       []ledger.Entry `json:"data"`
		HasMore    bool           `json:"has_more"`
		NextCursor string         `json:"next_cursor"`
	}
	var amounts []int64
	cursor := ""
	for pages := 0; pages < 10; pages++ {
		path := "/accounts/" + alice + "/entries?limit=2"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		r := c.get(path)
		if r.status != http.StatusOK {
			t.Fatalf("list entries: status %d: %s", r.status, r.body)
		}
		var p page
		if err := json.Unmarshal(r.body, &p); err != nil {
			t.Fatal(err)
		}
		for _, e := range p.Data {
			amounts = append(amounts, e.Amount)
		}
		if !p.HasMore {
			break
		}
		cursor = p.NextCursor
	}
	if fmt.Sprint(amounts) != "[5 4 3 2 1]" {
		t.Errorf("amounts across pages = %v, want [5 4 3 2 1]", amounts)
	}
}

func TestRequestValidation(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)

	cases := []struct {
		name       string
		method     string
		path       string
		key        string
		body       string
		wantStatus int
		wantCode   string
	}{
		{"malformed JSON", "POST", "/transfers", "k1", `{"amount":`, 400, "invalid_request"},
		{"unknown field", "POST", "/transfers", "k2", `{"ammount":5}`, 400, "invalid_request"},
		{"fractional amount", "POST", "/transfers", "k3", `{"from_account_id":"a","to_account_id":"b","amount":1.5,"currency":"USD"}`, 400, "invalid_request"},
		{"zero amount", "POST", "/transfers", "k4", transferBody(world, alice, 0), 400, "invalid_request"},
		{"unknown account", "POST", "/transfers", "k5", transferBody(world, "acc_missing", 5), 404, "account_not_found"},
		{"bad currency on account", "POST", "/accounts", "", `{"currency":"dollars"}`, 400, "invalid_request"},
		{"account not found", "GET", "/accounts/acc_missing", "", "", 404, "account_not_found"},
		{"balance of unknown account", "GET", "/accounts/acc_missing/balance", "", "", 404, "account_not_found"},
		{"entries of unknown account", "GET", "/accounts/acc_missing/entries", "", "", 404, "account_not_found"},
		{"bad cursor", "GET", "/accounts/" + alice + "/entries?cursor=%21%21", "", "", 400, "invalid_request"},
		{"bad limit", "GET", "/accounts/" + alice + "/entries?limit=0", "", "", 400, "invalid_request"},
		{"transaction not found", "GET", "/transactions/txn_missing", "", "", 404, "transaction_not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := c.do(tc.method, tc.path, tc.key, tc.body)
			if r.status != tc.wantStatus || r.errorCode() != tc.wantCode {
				t.Errorf("status %d code %q, want %d %q (body: %s)", r.status, r.errorCode(), tc.wantStatus, tc.wantCode, r.body)
			}
		})
	}
}

func TestAccountCreationWithAndWithoutKey(t *testing.T) {
	c := newClient(t)

	first := c.post("/accounts", "open-1", `{"name":"alice","currency":"USD"}`)
	retry := c.post("/accounts", "open-1", `{"name":"alice","currency":"USD"}`)
	if first.status != http.StatusCreated || retry.status != http.StatusCreated || !retry.replayed {
		t.Fatalf("statuses %d and %d, replayed %t; want 201, 201, replayed", first.status, retry.status, retry.replayed)
	}
	if !bytes.Equal(first.body, retry.body) {
		t.Errorf("retry created a different account:\n first: %s\n retry: %s", first.body, retry.body)
	}

	// Without a key every request creates a new account.
	a := c.post("/accounts", "", `{"name":"bob","currency":"USD"}`)
	b := c.post("/accounts", "", `{"name":"bob","currency":"USD"}`)
	if bytes.Equal(a.body, b.body) {
		t.Errorf("two unkeyed requests returned the same account")
	}
}

func TestHealthAndReconciliationEndpoints(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)
	c.post("/transfers", "fund", transferBody(world, alice, 1000))

	if r := c.get("/healthz"); r.status != http.StatusOK {
		t.Errorf("healthz: status %d", r.status)
	}
	r := c.get("/admin/reconciliation")
	if r.status != http.StatusOK {
		t.Fatalf("reconciliation: status %d: %s", r.status, r.body)
	}
	var report recon.Report
	if err := json.Unmarshal(r.body, &report); err != nil {
		t.Fatal(err)
	}
	if !report.OK || report.Transactions != 1 {
		t.Errorf("report = %+v, want OK with 1 transaction", report)
	}
}

// PostgreSQL cannot store a NUL byte or invalid UTF-8 in a text column and
// says so with SQLSTATE 22021. That is the client's mistake, wherever the
// text arrived: in the body, in the path or in the Idempotency-Key.
func TestTextPostgresCannotStoreIsRefused(t *testing.T) {
	c := newClient(t)
	world, alice := c.createAccount(true), c.createAccount(false)

	// rawKey sends an Idempotency-Key that is not valid UTF-8.
	rawKey := func(path, key, body string) response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, c.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header["Idempotency-Key"] = []string{key}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		return response{status: resp.StatusCode, body: data}
	}

	withDescription := func(description string) string {
		return fmt.Sprintf(`{"from_account_id":%q,"to_account_id":%q,"amount":5,"currency":"USD","description":%s}`,
			world, alice, description)
	}
	cases := []struct {
		name string
		send func() response
	}{
		{"NUL in an account name, no key", func() response {
			return c.post("/accounts", "", `{"currency":"USD","name":"a\u0000b"}`)
		}},
		{"NUL in an account name, with key", func() response {
			return c.post("/accounts", "nul-1", `{"currency":"USD","name":"a\u0000b"}`)
		}},
		{"NUL in a transfer description", func() response {
			return c.post("/transfers", "nul-2", withDescription(`"a\u0000b"`))
		}},
		{"NUL in an account id in the body", func() response {
			return c.post("/transfers", "nul-3", `{"from_account_id":"acc_\u0000","to_account_id":"acc_x","amount":5,"currency":"USD"}`)
		}},
		{"NUL in a transaction description", func() response {
			return c.post("/transactions", "nul-4", fmt.Sprintf(
				`{"description":"\u0000","entries":[{"account_id":%q,"amount":-5},{"account_id":%q,"amount":5}]}`, world, alice))
		}},
		{"NUL in a reversal description", func() response {
			txn := c.post("/transfers", "nul-5", transferBody(world, alice, 5))
			var created ledger.Transaction
			json.Unmarshal(txn.body, &created)
			return c.post("/transactions/"+created.ID+"/reverse", "nul-6", `{"description":"\u0000"}`)
		}},
		{"NUL in the path: account", func() response { return c.get("/accounts/%00") }},
		{"NUL in the path: balance", func() response { return c.get("/accounts/acc_%00/balance") }},
		{"NUL in the path: entries", func() response { return c.get("/accounts/%00/entries") }},
		{"NUL in the path: transaction", func() response { return c.get("/transactions/%00") }},
		{"NUL in the path: reversal", func() response { return c.post("/transactions/%00/reverse", "nul-7", "") }},
		{"invalid UTF-8 in the path: account", func() response { return c.get("/accounts/%ff") }},
		{"invalid UTF-8 in the path: transaction", func() response { return c.get("/transactions/%ff") }},
		{"invalid UTF-8 in the path: reversal", func() response { return c.post("/transactions/%ff/reverse", "nul-8", "") }},
		{"invalid UTF-8 in the Idempotency-Key", func() response {
			return rawKey("/transfers", "key-\xff", transferBody(world, alice, 5))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.send()
			if r.status != http.StatusBadRequest || r.errorCode() != "invalid_request" {
				t.Errorf("got %d %s, want 400 invalid_request", r.status, r.body)
			}
		})
	}

	// None of it may have moved money: only the transfer the reversal case
	// made on purpose.
	if got := c.balance(alice); got != 5 {
		t.Errorf("alice has %d, want 5", got)
	}
}

// Reconciliation reads the whole ledger, so its duration grows with it and
// soon exceeds the time allowed for an ordinary request. It has a limit of
// its own.
func TestReconciliationHasItsOwnTimeout(t *testing.T) {
	// An ordinary request gets no time at all; reconciliation gets plenty.
	c := newClientWithTimeouts(t, time.Nanosecond, 10*time.Second)

	if r := c.get("/accounts/acc_missing"); r.status != http.StatusServiceUnavailable || r.errorCode() != "timeout" {
		t.Fatalf("ordinary request: got %d %s, want 503 timeout", r.status, r.body)
	}
	if r := c.get("/admin/reconciliation"); r.status != http.StatusOK {
		t.Errorf("reconciliation: got %d %s, want 200", r.status, r.body)
	}
}
