// Package api is the HTTP layer. It decodes requests, runs ledger operations
// inside the idempotency layer, and encodes responses. It contains no
// accounting rules of its own.
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MarcHuang168/ledger/internal/idem"
	"github.com/MarcHuang168/ledger/internal/ledger"
	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
)

const (
	maxBodyBytes  = 1 << 20 // 1 MiB
	maxKeyLen     = 255
	defaultLimit  = 50
	maxLimit      = 200
	headerIdemKey = "Idempotency-Key"
	headerReplay  = "Idempotent-Replayed"
)

// Server holds the dependencies of the HTTP handlers.
type Server struct {
	DB   *pgxpool.Pool
	Idem *idem.Store
	Log  *slog.Logger
	// RequestTimeout bounds each request, including its database work.
	RequestTimeout time.Duration
	// ReconTimeout bounds GET /admin/reconciliation instead. That request
	// reads every entry, so its duration grows with the ledger: 31 s at 52
	// million entries, where everything else takes milliseconds.
	ReconTimeout time.Duration
}

// Handler returns the routed HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern string, timeout time.Duration, handler http.HandlerFunc) {
		mux.Handle(pattern, withLimits(timeout, handler))
	}
	handle("GET /healthz", s.RequestTimeout, s.handleHealth)
	handle("POST /accounts", s.RequestTimeout, s.handleCreateAccount)
	handle("GET /accounts/{id}", s.RequestTimeout, s.handleGetAccount)
	handle("GET /accounts/{id}/balance", s.RequestTimeout, s.handleGetBalance)
	handle("GET /accounts/{id}/entries", s.RequestTimeout, s.handleListEntries)
	handle("POST /transfers", s.RequestTimeout, s.handleTransfer)
	handle("POST /transactions", s.RequestTimeout, s.handlePostTransaction)
	handle("GET /transactions/{id}", s.RequestTimeout, s.handleGetTransaction)
	handle("POST /transactions/{id}/reverse", s.RequestTimeout, s.handleReverse)
	handle("GET /admin/reconciliation", s.ReconTimeout, s.handleReconciliation)
	return s.withRecover(mux)
}

// --- middleware --------------------------------------------------------------

// withLimits bounds the time a request may take and the size of its body.
func withLimits(timeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) withRecover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil {
				s.Log.Error("panic in handler", "path", r.URL.Path, "panic", p)
				writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// --- write endpoints ---------------------------------------------------------

type createAccountRequest struct {
	Name          string `json:"name"`
	Currency      string `json:"currency"`
	AllowNegative bool   `json:"allow_negative"`
}

func (s *Server) handleCreateAccount(w http.ResponseWriter, r *http.Request) {
	var req createAccountRequest
	if !decodeJSON(w, r, &req, false) {
		return
	}
	s.mutate(w, r, "POST /accounts", req, false, func(tx pgx.Tx) (int, any, string, error) {
		account, err := ledger.CreateAccount(r.Context(), tx, ledger.CreateAccountParams{
			Name:          req.Name,
			Currency:      req.Currency,
			AllowNegative: req.AllowNegative,
		})
		return http.StatusCreated, account, "", err
	})
}

type transferRequest struct {
	FromAccountID string `json:"from_account_id"`
	ToAccountID   string `json:"to_account_id"`
	Amount        int64  `json:"amount"`
	Currency      string `json:"currency"`
	Description   string `json:"description"`
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var req transferRequest
	if !decodeJSON(w, r, &req, false) {
		return
	}
	s.mutate(w, r, "POST /transfers", req, true, func(tx pgx.Tx) (int, any, string, error) {
		txn, err := ledger.Transfer(r.Context(), tx, ledger.TransferParams{
			FromAccountID: req.FromAccountID,
			ToAccountID:   req.ToAccountID,
			Amount:        req.Amount,
			Currency:      req.Currency,
			Description:   req.Description,
		})
		return http.StatusCreated, txn, txn.ID, err
	})
}

type postTransactionRequest struct {
	Description string             `json:"description"`
	Entries     []postEntryRequest `json:"entries"`
}

type postEntryRequest struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"` // signed: negative takes from the account
}

// handlePostTransaction posts a transaction with more than two entries, such
// as a payment split between a merchant and a fee account.
func (s *Server) handlePostTransaction(w http.ResponseWriter, r *http.Request) {
	var req postTransactionRequest
	if !decodeJSON(w, r, &req, false) {
		return
	}
	s.mutate(w, r, "POST /transactions", req, true, func(tx pgx.Tx) (int, any, string, error) {
		legs := make([]ledger.Leg, len(req.Entries))
		for i, e := range req.Entries {
			legs[i] = ledger.Leg{AccountID: e.AccountID, Amount: e.Amount}
		}
		txn, err := ledger.Post(r.Context(), tx, ledger.PostParams{Description: req.Description, Legs: legs})
		return http.StatusCreated, txn, txn.ID, err
	})
}

type reverseRequest struct {
	Description string `json:"description"`
}

func (s *Server) handleReverse(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req reverseRequest
	if !decodeJSON(w, r, &req, true) {
		return
	}
	s.mutate(w, r, "POST /transactions/"+id+"/reverse", req, true, func(tx pgx.Tx) (int, any, string, error) {
		txn, err := ledger.Reverse(r.Context(), tx, id, req.Description)
		return http.StatusCreated, txn, txn.ID, err
	})
}

// operation is the body of a write endpoint. It returns the success status and
// response value, the ledger transaction it created (if any), and an error.
type operation func(tx pgx.Tx) (status int, response any, transactionID string, err error)

// mutate runs op in a database transaction and writes the HTTP response.
//
// With an Idempotency-Key the transaction is managed by the idempotency layer,
// which stores the response next to the ledger write. Without one (allowed
// only where keyRequired is false) op runs in a plain transaction.
//
// route and payload identify the request: they are hashed so that reusing a
// key for a different request is detected. payload is the decoded request, so
// two bodies that differ only in whitespace or field order hash the same.
func (s *Server) mutate(w http.ResponseWriter, r *http.Request, route string, payload any, keyRequired bool, op operation) {
	ctx := r.Context()

	key := r.Header.Get(headerIdemKey)
	if len(key) > maxKeyLen {
		writeError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key must be at most 255 bytes")
		return
	}
	if key == "" && keyRequired {
		writeError(w, http.StatusBadRequest, "idempotency_key_required",
			"this endpoint requires an Idempotency-Key header")
		return
	}

	// run adapts op to the idempotency layer. A business refusal
	// (*ledger.Error) is a normal, storable response; any other error aborts.
	run := func(tx pgx.Tx) (idem.Response, error) {
		status, value, txnID, err := op(tx)
		var refusal *ledger.Error
		if errors.As(err, &refusal) {
			status, value, txnID, err = statusFor(refusal.Code), errorBody(string(refusal.Code), refusal.Message), "", nil
		}
		if err != nil {
			return idem.Response{}, err
		}
		body, err := json.Marshal(value)
		if err != nil {
			return idem.Response{}, err
		}
		return idem.Response{Status: status, Body: body, TransactionID: txnID}, nil
	}

	var (
		resp idem.Response
		err  error
	)
	if key == "" {
		err = store.InTx(ctx, s.DB, func(tx pgx.Tx) error {
			var runErr error
			if resp, runErr = run(tx); runErr != nil {
				return runErr
			}
			if resp.Status >= 400 {
				return errRefused // roll back; resp is still sent below
			}
			return nil
		})
		if errors.Is(err, errRefused) {
			err = nil
		}
	} else {
		canonical, marshalErr := json.Marshal(payload)
		if marshalErr != nil {
			s.fail(w, r, marshalErr)
			return
		}
		resp, err = s.Idem.Execute(ctx, key, idem.HashRequest(route, string(canonical)), run)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if resp.Replayed {
		w.Header().Set(headerReplay, "true")
	}
	w.WriteHeader(resp.Status)
	w.Write(resp.Body)
}

// errRefused makes store.InTx roll back after a business refusal on the
// no-idempotency-key path.
var errRefused = errors.New("refused")

// --- read endpoints ----------------------------------------------------------

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.DB.Ping(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database_unavailable", "database is not reachable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleGetAccount(w http.ResponseWriter, r *http.Request) {
	account, err := ledger.GetAccount(r.Context(), s.DB, r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, account)
}

type balanceResponse struct {
	AccountID string `json:"account_id"`
	Currency  string `json:"currency"`
	Balance   int64  `json:"balance"`
}

func (s *Server) handleGetBalance(w http.ResponseWriter, r *http.Request) {
	account, err := ledger.GetAccount(r.Context(), s.DB, r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, balanceResponse{
		AccountID: account.ID,
		Currency:  account.Currency,
		Balance:   account.Balance,
	})
}

type entriesResponse struct {
	Data       []ledger.Entry `json:"data"`
	HasMore    bool           `json:"has_more"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

func (s *Server) handleListEntries(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")

	limit := defaultLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxLimit {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 200")
			return
		}
		limit = n
	}
	var before int64
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		n, err := decodeCursor(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "cursor is not valid")
			return
		}
		before = n
	}

	if _, err := ledger.GetAccount(ctx, s.DB, id); err != nil {
		s.fail(w, r, err)
		return
	}
	// Ask for one extra row to learn whether another page exists.
	entries, err := ledger.ListEntries(ctx, s.DB, id, before, limit+1)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp := entriesResponse{Data: entries}
	if len(entries) > limit {
		resp.Data = entries[:limit]
		resp.HasMore = true
		resp.NextCursor = encodeCursor(resp.Data[limit-1].ID)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetTransaction(w http.ResponseWriter, r *http.Request) {
	txn, err := ledger.GetTransaction(r.Context(), s.DB, r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, txn)
}

func (s *Server) handleReconciliation(w http.ResponseWriter, r *http.Request) {
	report, err := recon.Run(r.Context(), s.DB)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// --- helpers -----------------------------------------------------------------

// The cursor is the id of the last entry on the previous page. It is base64
// encoded only so that clients treat it as opaque.
func encodeCursor(id int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(id, 10)))
}

func decodeCursor(cursor string) (int64, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, err
	}
	id, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || id < 1 {
		return 0, errors.New("invalid cursor")
	}
	return id, nil
}

// decodeJSON reads the request body into v and writes a 400 on failure.
// Unknown fields are rejected so a typo such as "ammount" is not silently
// ignored. allowEmpty permits a missing body.
func decodeJSON(w http.ResponseWriter, r *http.Request, v any, allowEmpty bool) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == io.EOF && allowEmpty {
		return true
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "request body is not valid JSON: "+err.Error())
		return false
	}
	if dec.More() {
		writeError(w, http.StatusBadRequest, "invalid_request", "request body must contain a single JSON object")
		return false
	}
	return true
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func errorBody(code, message string) errorResponse {
	return errorResponse{Error: errorDetail{Code: code, Message: message}}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody(code, message))
}

// statusFor maps a ledger refusal to an HTTP status.
func statusFor(code ledger.Code) int {
	switch code {
	case ledger.CodeInvalid:
		return http.StatusBadRequest
	case ledger.CodeAccountNotFound, ledger.CodeTransactionNotFound:
		return http.StatusNotFound
	case ledger.CodeAlreadyReversed:
		return http.StatusConflict
	case ledger.CodeInsufficientFunds, ledger.CodeCurrencyMismatch, ledger.CodeCannotReverseReversal:
		return http.StatusUnprocessableEntity
	}
	return http.StatusInternalServerError
}

// databaseUnavailable reports whether the request failed for a reason that
// has nothing to do with the request itself. Either PostgreSQL turned it
// away: it is out of connections or other resources (SQLSTATE class 53), the
// connection failed (class 08), or the server is shutting down or terminated
// the session (57P01-57P03). Or PostgreSQL could not be reached at all, or
// the connection broke without a word from it. These are temporary, so the
// client is told to retry (503) instead of being shown an internal error
// (500).
func databaseUnavailable(err error) bool {
	if store.ConnectionLost(err) {
		return true
	}
	state := store.SQLState(err)
	if len(state) != 5 {
		return false
	}
	switch state[:2] {
	case "08", "53":
		return true
	}
	return state == "57P01" || state == "57P02" || state == "57P03"
}

// fail writes the response for an error that is not a stored business
// refusal. 409 and 503 tell the client to retry with the same key; 500 is
// logged because it means a bug or an infrastructure failure.
//
// Text that PostgreSQL cannot store (a NUL byte, invalid UTF-8) is caught
// here, by the database's own answer, and not by checking each field before
// it is used: the text can arrive in a body field, in the path or in the
// Idempotency-Key, and a check per field is a check that the next field
// forgets.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var refusal *ledger.Error
	switch {
	case errors.As(err, &refusal):
		writeError(w, statusFor(refusal.Code), string(refusal.Code), refusal.Message)
	case errors.Is(err, idem.ErrKeyReuse):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_key_reuse", err.Error())
	case errors.Is(err, idem.ErrKeyInUse):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusConflict, "idempotency_key_in_use", err.Error())
	case store.SQLState(err) == store.StateInvalidText:
		writeError(w, http.StatusBadRequest, "invalid_request",
			"text must be valid UTF-8 and must not contain a NUL byte")
	case store.SQLState(err) == store.StateLockNotAvailable:
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "lock_timeout", "the accounts are busy, retry with the same Idempotency-Key")
	case databaseUnavailable(err):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "database_unavailable", "the database is not accepting work, retry with the same Idempotency-Key")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeError(w, http.StatusServiceUnavailable, "timeout", "the request timed out, retry with the same Idempotency-Key")
	default:
		s.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
	}
}
