package main

import (
	"net/url"
	"strings"
	"testing"
	"time"
)

// A fault that is switched on must have happened at least once, or the run
// has not tested it and may not count as passed.
func TestUnfiredFaults(t *testing.T) {
	on := config{KillEvery: 5 * time.Second, DBKillEvery: 7 * time.Second}
	for _, tc := range []struct {
		name               string
		cfg                config
		kills, terminated  int64
		wantUnfired        int
		wantMentionedFlags []string
	}{
		{"both fired", on, 2, 13, 0, nil},
		{"neither fired", on, 0, 0, 2, []string{"-kill-every 5s", "-db-kill-every 7s"}},
		{"only kills fired", on, 1, 0, 1, []string{"-db-kill-every 7s"}},
		{"only disconnects fired", on, 0, 9, 1, []string{"-kill-every 5s"}},
		{"both switched off", config{}, 0, 0, 0, nil},
		{"kills off, disconnects fired", config{DBKillEvery: time.Second}, 0, 4, 0, nil},
	} {
		got := unfiredFaults(tc.cfg, tc.kills, tc.terminated)
		if len(got) != tc.wantUnfired {
			t.Errorf("%s: %d unfired faults %q, want %d", tc.name, len(got), got, tc.wantUnfired)
			continue
		}
		for _, flag := range tc.wantMentionedFlags {
			if !strings.Contains(strings.Join(got, "\n"), flag) {
				t.Errorf("%s: %q does not name %s", tc.name, got, flag)
			}
		}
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
