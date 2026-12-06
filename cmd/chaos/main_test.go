package main

import (
	"net/url"
	"strings"
	"testing"
	"time"
)

// A fault that is switched on must have happened at least once, or the run
// has not tested it and may not count as passed.
func TestInvalidReasons(t *testing.T) {
	allOn := config{
		KillEvery: 5 * time.Second, DBKillEvery: 7 * time.Second,
		DBCutEvery: 11 * time.Second, DBSlowEvery: 13 * time.Second,
		DropRequest: 0.01, DropResponse: 0.02,
	}
	allFired := faultCounts{serverKills: 2, dbTerminated: 13, dbCuts: 1, dbSlowPeriods: 1, requestsDropped: 40, responsesDropped: 90}
	with := func(change func(*faultCounts)) faultCounts {
		n := allFired
		change(&n)
		return n
	}

	for _, tc := range []struct {
		name   string
		cfg    config
		counts faultCounts
		want   []string // one distinctive piece of each expected reason
	}{
		{"every fault fired", allOn, allFired, nil},
		{"nothing fired", allOn, faultCounts{},
			[]string{"-kill-every 5s", "-db-kill-every 7s", "-db-cut-every 11s", "-db-slow-every 13s", "-drop-request 0.01", "-drop-response 0.02"}},
		{"no server kill", allOn, with(func(n *faultCounts) { n.serverKills = 0 }), []string{"-kill-every 5s"}},
		{"no connection terminated", allOn, with(func(n *faultCounts) { n.dbTerminated = 0 }), []string{"-db-kill-every 7s"}},
		{"no link cut", allOn, with(func(n *faultCounts) { n.dbCuts = 0 }), []string{"-db-cut-every 11s"}},
		{"no slow period", allOn, with(func(n *faultCounts) { n.dbSlowPeriods = 0 }), []string{"-db-slow-every 13s"}},
		{"no lost request", allOn, with(func(n *faultCounts) { n.requestsDropped = 0 }), []string{"-drop-request 0.01"}},
		{"no lost response", allOn, with(func(n *faultCounts) { n.responsesDropped = 0 }), []string{"-drop-response 0.02"}},
		{"a lost request was answered", allOn, with(func(n *faultCounts) { n.lossyAnswered = 3 }), []string{"3 requests"}},
		{"everything switched off", config{}, faultCounts{}, nil},
		{"only kills on, and they fired", config{KillEvery: time.Second}, faultCounts{serverKills: 4}, nil},
	} {
		got := invalidReasons(tc.cfg, tc.counts)
		if len(got) != len(tc.want) {
			t.Errorf("%s: got %d reasons %q, want %d", tc.name, len(got), got, len(tc.want))
			continue
		}
		for i, piece := range tc.want {
			if !strings.Contains(got[i], piece) {
				t.Errorf("%s: reason %q does not mention %q", tc.name, got[i], piece)
			}
		}
	}
}

// The server must reach the same database through the proxy as the harness
// reaches directly: only the host and port may change.
func TestServerURLThroughProxy(t *testing.T) {
	in := "postgres://postgres:secret@db.internal/ledger?sslmode=disable&options=-c%20synchronous_commit%3Doff"

	addr, err := hostPort(in)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "db.internal:5432" {
		t.Errorf("hostPort = %q, want db.internal:5432 (the default port)", addr)
	}
	if addr, _ := hostPort("postgres://localhost:6543/ledger"); addr != "localhost:6543" {
		t.Errorf("hostPort = %q, want localhost:6543", addr)
	}
	if _, err := hostPort("postgres:///ledger?host=/var/run/postgresql"); err == nil {
		t.Error("hostPort accepted a URL without a host; a Unix socket cannot be proxied")
	}

	out, err := withHost(in, "127.0.0.1:50123")
	if err != nil {
		t.Fatal(err)
	}
	want := "postgres://postgres:secret@127.0.0.1:50123/ledger?sslmode=disable&options=-c%20synchronous_commit%3Doff"
	if out != want {
		t.Errorf("withHost changed more than the host:\n got %s\nwant %s", out, want)
	}
}

// The URL handed to the server must mean the same as the one the harness was
// given. A space re-encoded as "+" once broke the options parameter.
func TestWithApplicationNameKeepsOtherParametersIntact(t *testing.T) {
	in := "postgres://postgres:secret@localhost:5432/ledger?sslmode=disable&options=-c%20synchronous_commit%3Doff"

	out, err := withApplicationName(in, "ledger-chaos-target")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "+") {
		t.Errorf("URL contains a '+', which pgx reads literally: %s", out)
	}

	u, err := url.Parse(out)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"sslmode":          "disable",
		"options":          "-c synchronous_commit=off",
		"application_name": "ledger-chaos-target",
	}
	for key, value := range want {
		if got := u.Query().Get(key); got != value {
			t.Errorf("%s = %q, want %q", key, got, value)
		}
	}
	if u.Host != "localhost:5432" || u.Path != "/ledger" || u.User.Username() != "postgres" {
		t.Errorf("host, path or user changed: %s", out)
	}
}

func TestDatasetIDRoundTrip(t *testing.T) {
	for _, d := range []dataset{
		{name: "m1", customers: 1000, merchants: 50, fees: 1},
		{name: "m16", customers: 1000, merchants: 50, fees: 16},
		{name: "u", customers: 200},
	} {
		for index := 0; index < d.size(); index++ {
			id := d.id(index)
			got, ok := d.indexOf(id)
			if !ok || got != index {
				t.Fatalf("dataset %q: indexOf(id(%d) = %q) = %d, %t", d.name, index, id, got, ok)
			}
		}
		for _, foreign := range []string{d.worldID(), "acc_other" + "c000000001", "acc_" + d.name + "c999999999", "acc_" + d.name + "x000000001"} {
			if _, ok := d.indexOf(foreign); ok {
				t.Errorf("dataset %q: indexOf(%q) succeeded, want not found", d.name, foreign)
			}
		}
	}
}

func TestZipfStaysInRangeAndFavoursLowRanks(t *testing.T) {
	const n, draws = 1000, 200_000
	z := newZipf(n, merchantSkew)
	rng := newTestRand()
	counts := make([]int, n)
	for i := 0; i < draws; i++ {
		r := z.next(rng)
		if r < 0 || r >= n {
			t.Fatalf("rank %d out of range [0, %d)", r, n)
		}
		counts[r]++
	}
	top10 := 0
	for _, c := range counts[:n/10] {
		top10 += c
	}
	// With a skew of 0.99 the most popular tenth takes the large majority.
	if share := float64(top10) / draws; share < 0.6 {
		t.Errorf("top 10%% of ranks got %.0f%% of draws, want well over half", share*100)
	}
	if counts[0] <= counts[n-1] {
		t.Errorf("rank 0 drawn %d times, last rank %d times: no skew", counts[0], counts[n-1])
	}
}
