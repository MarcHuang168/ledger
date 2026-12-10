package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

// pgError imitates a database error carrying a SQLSTATE code.
type pgError struct{ state string }

func (e *pgError) Error() string    { return "pg error " + e.state }
func (e *pgError) SQLState() string { return e.state }

// Errors that mean "the database cannot take this right now" must tell the
// client to retry (503), not report an internal error (500).
func TestFailMapsDatabaseErrors(t *testing.T) {
	s := &Server{Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"too many connections", &pgError{"53300"}, http.StatusServiceUnavailable},
		{"wrapped: too many connections", fmt.Errorf("failed to connect: %w", &pgError{"53300"}), http.StatusServiceUnavailable},
		{"connection failure", &pgError{"08006"}, http.StatusServiceUnavailable},
		{"session terminated by administrator", &pgError{"57P01"}, http.StatusServiceUnavailable},
		{"lock timeout", &pgError{"55P03"}, http.StatusServiceUnavailable},
		{"connection broke without an answer", fmt.Errorf("commit: %w", io.ErrUnexpectedEOF), http.StatusServiceUnavailable},
		{"request ran out of time", fmt.Errorf("query: %w", context.DeadlineExceeded), http.StatusServiceUnavailable},
		{"text PostgreSQL cannot store is the client's mistake", &pgError{"22021"}, http.StatusBadRequest},
		{"constraint violation is a bug", &pgError{"23505"}, http.StatusInternalServerError},
		{"unknown error is a bug", errors.New("boom"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			s.fail(rec, httptest.NewRequest(http.MethodPost, "/transfers", nil), tc.err)
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d (body: %s)", rec.Code, tc.want, rec.Body)
			}
		})
	}
}
