// Command recon runs the reconciliation checks once, prints the report as
// JSON, and exits with status 1 if any invariant is violated. It is meant for
// cron jobs and CI.
//
//	DATABASE_URL=postgres://... recon
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/MarcHuang168/ledger/internal/recon"
	"github.com/MarcHuang168/ledger/internal/store"
)

func main() {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		fmt.Fprintln(os.Stderr, "recon: DATABASE_URL is required")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	db, err := store.Open(ctx, databaseURL, 2)
	if err != nil {
		fmt.Fprintln(os.Stderr, "recon:", err)
		os.Exit(2)
	}
	defer db.Close()

	report, err := recon.Run(ctx, db)
	if err != nil {
		fmt.Fprintln(os.Stderr, "recon:", err)
		os.Exit(2)
	}

	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	out.Encode(report)
	if !report.OK {
		os.Exit(1)
	}
}
