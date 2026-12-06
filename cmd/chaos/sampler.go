package main

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// connectionSampler answers "where does the time go?" from the database's
// side. Four times a second it asks PostgreSQL what each of the server's
// connections is doing at that instant and sorts them into buckets. Averaged
// over a run, the buckets show whether transactions are mostly working,
// mostly waiting for each other's row locks, or mostly waiting for the
// application to send its next statement.
type connectionSampler struct {
	mu      sync.Mutex
	samples int
	totals  map[string]int
}

// The buckets, in the order they are reported.
var connectionStates = []struct{ key, label string }{
	{"row_lock", "waiting for a row lock held by another transaction"},
	{"between_statements", "inside a transaction, waiting for the server's next statement"},
	{"executing", "executing a statement"},
	{"postgres_internal", "waiting inside PostgreSQL (WAL flush, I/O, internal locks)"},
	{"idle", "idle"},
}

func (s *connectionSampler) run(db *pgxpool.Pool, applicationName string, stop <-chan struct{}) {
	s.totals = map[string]int{}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			s.sample(db, applicationName)
		}
	}
}

func (s *connectionSampler) sample(db *pgxpool.Pool, applicationName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := db.Query(ctx, `
		SELECT CASE
		         WHEN state = 'idle'                      THEN 'idle'
		         WHEN state LIKE 'idle in transaction%'   THEN 'between_statements'
		         WHEN wait_event_type = 'Lock'            THEN 'row_lock'
		         WHEN wait_event_type IN ('LWLock', 'IO', 'IPC', 'BufferPin') THEN 'postgres_internal'
		         ELSE 'executing'
		       END AS bucket,
		       count(*)
		FROM pg_stat_activity
		WHERE application_name = $1
		GROUP BY 1`, applicationName)
	if err != nil {
		return
	}
	defer rows.Close()

	counts := map[string]int{}
	for rows.Next() {
		var (
			bucket string
			n      int
		)
		if rows.Scan(&bucket, &n) != nil {
			return
		}
		counts[bucket] = n
	}
	if rows.Err() != nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples++
	for bucket, n := range counts {
		s.totals[bucket] += n
	}
}

// averages returns the mean number of connections in each bucket.
func (s *connectionSampler) averages() map[string]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]float64{}
	if s.samples == 0 {
		return out
	}
	keys := make([]string, 0, len(s.totals))
	for k := range s.totals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out[k] = round(float64(s.totals[k])/float64(s.samples), 1)
	}
	return out
}
