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
	var fp string
	if autoTLS {
		fp = identity.Fingerprint(srv.Certificate())
	} else {
		roots = x509.NewCertPool()
		roots.AddCert(srv.Certificate())
	}
	c, err := New(ctx, addr.String(), roots, p, "", "", fp)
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
	if r.PayloadBytes <= 0 || r.Status == "incomplete" || len(r.Phases) != 4 || r.Phases["tcp"].Metrics["failure_pct"] != 0 || r.Phases["https"].Metrics["parallel.load_ms"] <= 0 {
		t.Fatal(r.Status, r.PayloadBytes, r.Problems)
	}
	for _, stage := range []string{"down1", "up1", "down4", "up4", "duplex"} {
		if r.Phases["bulk"].Metrics[stage+".load_udp.sent"] == 0 {
			t.Fatalf("missing independent UDP probes during %s: %v", stage, r.Problems)
		}
	}
	for _, stream := range []string{"down1", "up1", "down4", "up4", "duplex.down", "duplex.up"} {
		if r.Phases["bulk"].Metrics[stream+".mean_mbps"] <= 0 {
			t.Fatalf("no measured goodput for %s", stream)
		}
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(c.Token)) {
		t.Fatal("session secret in report")
	}
	var parsed report.Report
	if e := json.Unmarshal(b, &parsed); e != nil {
		t.Fatal(e)
	}
	var out bytes.Buffer
	report.Render(&out, parsed)
	if !strings.Contains(out.String(), "tcp.p95_ms") {
		t.Fatal("missing user-visible timing")
	}
	t.Logf("report=%d bytes, payload=%d, warnings=%v", len(b), r.PayloadBytes, r.Problems)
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
