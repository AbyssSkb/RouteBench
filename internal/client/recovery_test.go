package client

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestPhaseIsolation(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 32<<30)
	// Exercise real HTTP/2 error handling, then real TLS uploads and HTTPS.
	s.Mux.HandleFunc("GET /udp/run", func(w http.ResponseWriter, r *http.Request) { http.Error(w, "UDP control failed", 502) })
	for _, path := range []string{"GET /bulk/0/0", "GET /bulk/4/0"} {
		s.Mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) { http.Error(w, "gateway timeout", 504) })
	}
	var logs bytes.Buffer
	r, err := Run(t.Context(), c, &logs)
	if err != nil || r.Status != "partial" || r.Phases["udp"].Failure == "" || !strings.Contains(r.Phases["bulk"].Failure, "duplex") {
		t.Fatal(err, r.Status, r.Problems)
	}
	m := r.Phases["bulk"].Metrics
	for _, missing := range []string{"down1.mean_mbps", "down.single_vs_four_pct", "duplex.down.mean_mbps", "duplex.up.drop_vs_single_pct"} {
		if _, ok := m[missing]; ok {
			t.Fatal("invented derived metric", missing)
		}
	}
	if m["up1.mean_mbps"] <= 0 || m["down4.mean_mbps"] <= 0 || r.Phases["https"].Metrics["parallel.load_ms"] <= 0 {
		t.Fatal("did not complete later tests", logs.String())
	}
	if _, err := json.Marshal(r); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetStopsLaterPhases(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), 1)
	r, err := Run(t.Context(), c, io.Discard)
	if err == nil || r.Status != "incomplete" || !strings.Contains(err.Error(), "payload budget exhausted") {
		t.Fatal(err, r.Status, r.Problems)
	}
	if _, ok := r.Phases["https"]; ok {
		t.Fatal("session rejection must halt subsequent phases")
	}
}
