package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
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
	if err != nil || r.Status != "partial" || r.Phases["udp"].Failure == "" || !strings.Contains(r.Phases["throughput"].Failure, "duplex") {
		t.Fatal(err, r.Status, r.Problems)
	}
	m := r.Phases["throughput"].Metrics
	for _, missing := range []string{"download.single.mean_mbps", "download.single_to_parallel_ratio_pct", "full_duplex.download.mean_mbps", "full_duplex.upload.reduction_vs_single_pct"} {
		if _, ok := m[missing]; ok {
			t.Fatal("invented derived metric", missing)
		}
	}
	if m["upload.single.mean_mbps"] <= 0 || m["download.parallel.mean_mbps"] <= 0 || r.Phases["https"].Metrics["parallel.load_time_ms"] <= 0 {
		t.Fatal("did not complete later tests", logs.String())
	}
	var b bytes.Buffer
	if err := r.WriteJSON(&b); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Diagnostics struct {
			Phases map[string]struct{ Failure string }
		}
	}
	if err := json.Unmarshal(b.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"udp", "throughput"} {
		if doc.Diagnostics.Phases[name].Failure != r.Phases[name].Failure {
			t.Errorf("lost %s error details", name)
		}
	}
}

func TestLoadProbesAfterAbandonedUDPChallenge(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), 1<<20)
	defer c.HTTP.CloseIdleConnections()
	var session protocol.Envelope
	if err := c.Control(t.Context(), "/start", &session); err != nil {
		t.Fatal(err)
	}
	c.Token = session.Token
	// Receive the stage ID, but never prove ownership of the UDP endpoint.
	req, err := c.Request(t.Context(), "/udp/open?stage=0")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if err != nil || n != 16 || resp.StatusCode != http.StatusOK {
		t.Fatal("initial UDP stage not opened", resp.Status, n, err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	received := false
	err = udp.LoadEcho(ctx, c, func(_ time.Time, rtt time.Duration) {
		if rtt > 0 {
			received = true
			stop()
		}
	})
	if err != nil || !received {
		t.Fatal("abandoned stage prevented a verified load echo", err)
	}
	var end protocol.FinalState
	if err := c.Control(t.Context(), "/end", &end); err != nil || end.Used == 0 {
		t.Fatal("load probe traffic was not accounted for", err, end.Used)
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
