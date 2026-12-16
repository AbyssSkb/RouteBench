package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/identity"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
	"github.com/AbyssSkb/RouteBench/internal/server"
)

func scaledPlan() protocol.Plan {
	// 1 Mbit/s for 192 ms = 20 x 1200 bytes, without fractional packets.
	return protocol.Plan{Handshakes: 5, Interval: 20 * time.Millisecond, UDPPackets: 6, UDPTick: 3 * time.Millisecond, StepTime: 192 * time.Millisecond, Warmup: 100 * time.Millisecond, Window: 500 * time.Millisecond, Bin: 100 * time.Millisecond, HTTPSRequests: 3}
}

func localPair(t *testing.T, p protocol.Plan, limit int64) (*benchmark.Client, *server.Server) {
	t.Helper()
	return testPair(t, p, limit, false)
}

func testPair(t *testing.T, p protocol.Plan, limit int64, autoTLS bool) (*benchmark.Client, *server.Server) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	srv := httptest.NewUnstartedServer(nil)
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	if autoTLS {
		cert, err := identity.ServerCertificate("", "", filepath.Join(t.TempDir(), "quota.json"))
		if err != nil {
			t.Fatal(err)
		}
		srv.TLS.Certificates = []tls.Certificate{cert}
	}
	addr := srv.Listener.Addr().(*net.TCPAddr)
	u, err := net.ListenUDP("udp4", &net.UDPAddr{IP: addr.IP, Port: addr.Port})
	if err != nil {
		t.Fatal(err)
	}
	s := &server.Server{Plan: p, UDP: u}
	srv.Config.Handler = server.Routes(ctx, s, server.Policy{File: filepath.Join(t.TempDir(), "quota"), PerRun: limit, Daily: limit})
	srv.StartTLS()
	t.Cleanup(func() {
		stop()
		u.Close()
		srv.Close()
		if err := s.Settle(); err != nil {
			t.Error(err)
		}
	})
	var roots *x509.CertPool
	if !autoTLS {
		roots = x509.NewCertPool()
		roots.AddCert(srv.Certificate())
	}
	c, err := New(ctx, addr.String(), roots, p, "", "")
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func TestEndToEnd(t *testing.T) {
	c, _ := testPair(t, scaledPlan(), 32<<30, true)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	r, err := Run(ctx, c, os.Stderr)
	if err != nil {
		t.Fatal(err, r.Problems)
	}
	if r.PayloadBytes <= 0 || r.Status == "incomplete" || len(r.Phases) != 5 || r.Phases["tcp_latency"].Metrics["failure_pct"] != 0 || r.Phases["https"].Metrics["parallel.load_time_ms"] <= 0 {
		t.Fatal(r.Status, r.PayloadBytes, r.Problems)
	}
	var b bytes.Buffer
	if err := r.WriteJSON(&b); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b.Bytes(), []byte(c.Token)) {
		t.Fatal("session secret in report")
	}
	var traces struct {
		Diagnostics struct {
			Stages []report.UDPStage `json:"udp_stages"`
		}
	}
	if err := json.Unmarshal(b.Bytes(), &traces); err != nil {
		t.Fatal(err)
	}
	stages := traces.Diagnostics.Stages
	if len(stages) < 3 || stages[0].Server == nil || stages[0].Server.Replies == 0 || len(stages[0].Attempts) == 0 {
		t.Fatal("missing verification evidence", stages)
	}
	if !stages[1].Reused || len(stages[1].Attempts) != 0 || stages[1].Status != "measured" {
		t.Fatal("unexpected revalidation or missing measurement", stages[1])
	}
	type probes struct {
		Sent int
	}
	type rate struct {
		IdleTCP struct {
			Attempts int
			P95      float64 `json:"p95_ms"`
		} `json:"idle_tcp"`
		Mean      float64 `json:"mean_mbps"`
		LoadedUDP probes  `json:"loaded_udp"`
	}
	type host struct {
		StartedAt time.Time `json:"started_at"`
		OS        string
	}
	var parsed struct {
		StartedAt    time.Time `json:"started_at"`
		FinishedAt   time.Time `json:"finished_at"`
		PayloadLimit int64     `json:"payload_limit_bytes"`
		Environment  struct{ Client, Server host }
		Metrics      struct {
			TCPThroughput struct {
				Download, Upload struct{ Single, Parallel rate }
				FullDuplex       struct {
					Download, Upload rate
					LoadedUDP        probes `json:"loaded_udp"`
				} `json:"full_duplex"`
			} `json:"tcp_throughput"`
			TCPLatency map[string]float64 `json:"tcp_latency"`
		}
		Samples struct {
			TCPLatency    []json.RawMessage `json:"tcp_latency"`
			UDPLatency    []json.RawMessage `json:"udp_latency"`
			UDPThroughput []json.RawMessage `json:"udp_throughput"`
			TCPThroughput json.RawMessage   `json:"tcp_throughput"`
			HTTPS         json.RawMessage
		}
	}
	if err := json.Unmarshal(b.Bytes(), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.StartedAt.IsZero() || !parsed.FinishedAt.After(parsed.StartedAt) || parsed.PayloadLimit < r.PayloadBytes {
		t.Fatal("invalid session timestamps or payload limit")
	}
	for _, h := range []host{parsed.Environment.Client, parsed.Environment.Server} {
		if h.StartedAt.IsZero() || h.OS == "" {
			t.Fatalf("missing environment data: %+v", h)
		}
	}
	if len(parsed.Samples.TCPLatency) != c.Plan.Handshakes || len(parsed.Samples.UDPLatency) != 3 || len(parsed.Samples.UDPThroughput) == 0 || len(parsed.Samples.TCPThroughput) == 0 || len(parsed.Samples.HTTPS) == 0 {
		t.Fatal("missing raw measurements")
	}
	if delta, ok := parsed.Metrics.TCPLatency["mean_absolute_delta_ms"]; !ok || delta != r.Phases["tcp_latency"].Metrics["mean_absolute_delta_ms"] {
		t.Fatal("missing or rounded TCP latency variation")
	}
	m := parsed.Metrics.TCPThroughput
	for _, stage := range []rate{m.Download.Single, m.Download.Parallel, m.Upload.Single, m.Upload.Parallel} {
		if stage.Mean <= 0 || stage.LoadedUDP.Sent <= 0 || stage.IdleTCP.Attempts != 40 || stage.IdleTCP.P95 <= 0 {
			t.Fatalf("missing goodput or load probes: %+v", m)
		}
	}
	if m.FullDuplex.Download.Mean <= 0 || m.FullDuplex.Upload.Mean <= 0 || m.FullDuplex.LoadedUDP.Sent <= 0 {
		t.Fatalf("incomplete duplex measurement: %+v", m.FullDuplex)
	}
	// A valid report must not lose either UDP table when other phases
	// run between them, even if one direction stopped escalating early.
	var summary strings.Builder
	report.Render(&summary, r)
	t.Log(summary.String())
	for _, row := range []string{"64 B", "1 Mbps"} {
		_, values, found := strings.Cut(summary.String(), "\n  "+row)
		if !found || strings.HasPrefix(strings.TrimSpace(values), "N/A") {
			t.Fatalf("missing UDP download measurement for %s", row)
		}
	}
	t.Logf("report=%d bytes, payload=%d", b.Len(), r.PayloadBytes)
}

func TestAccessAndLimit(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 12)
	defer c.HTTP.CloseIdleConnections()
	var env protocol.Envelope
	if err := c.Control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	req, _ := c.Request(t.Context(), "/end")
	req.Method = http.MethodPost
	res, e := c.HTTP.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != 403 {
		t.Fatal("accepted wrong token", res.StatusCode)
	}
	var other protocol.Envelope
	if e := c.Control(t.Context(), "/start", &other); e == nil {
		t.Fatal("concurrent session")
	}
	a := s.Current()
	if !a.Take(12) || a.Take(1) || s.Current() != nil {
		t.Fatal("limit did not cancel")
	}
	c.Token = env.Token
	var end protocol.FinalState
	if err := c.Control(t.Context(), "/end", &end); err != nil || !end.Limited || end.Used != 12 {
		t.Fatal(err, end)
	}
	if e := c.Control(t.Context(), "/end", &end); e == nil {
		t.Fatal("replayed token")
	}
}

func TestImmediateSameSourceRestart(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 1000)
	defer c.HTTP.CloseIdleConnections()
	for i := range 2 {
		var env protocol.Envelope
		if err := c.Control(t.Context(), "/start", &env); err != nil {
			t.Fatal("same source blocked after settlement", err)
		}
		c.Token = env.Token
		if env.Limit != int64(1000-100*i) || !s.Current().Take(100) {
			t.Fatal("retry did not respect remaining budget", env.Limit)
		}
		var end protocol.FinalState
		if err := c.Control(t.Context(), "/end", &end); err != nil || end.Used != 100 {
			t.Fatal("failed to settle", end, err)
		}
	}
}

func TestIncompatiblePlanClosesSession(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 100)
	c.Plan.Handshakes++
	var log bytes.Buffer
	r, err := Run(t.Context(), c, &log)
	if err == nil || !strings.Contains(err.Error(), "incompatible") || r.Status != "incomplete" || len(r.Problems) == 0 || s.Current() != nil {
		t.Fatal("incompatible plan did not fail cleanly", err, r.Status)
	}
}
