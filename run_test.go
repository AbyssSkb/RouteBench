package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFailedHandshakeNotFastSample(t *testing.T) {
	m := handshakeStats([]attempt{{ElapsedMS: 250}, {Failure: "reset"}, {Failure: "timeout", ElapsedMS: 5000}, {ElapsedMS: 501}, {ElapsedMS: 501}}).Metrics
	if m["failure_pct"] != 40 || m["p95_ms"] != 501 || m["max_consecutive_failures"] != 2 || m["jitter_ms"] != 0 || math.Abs(m["successful_over_250ms_pct"]-200./3) > 1e-9 {
		t.Fatal(m)
	}
	all := handshakeStats([]attempt{{Failure: "reset"}}).Metrics
	if _, ok := all["mean_ms"]; ok {
		t.Fatal("false latency for failed connection")
	}
	bound := handshakeStats(make([]attempt, 300)).Metrics["failure_iid_upper95_pct"]
	if bound < .99 || bound > 1 {
		t.Fatal(bound)
	}
}
func TestLedgerPersistentAndFailClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	p := policy{path, 10, 20}
	now := time.Date(2026, 8, 12, 23, 55, 0, 0, time.UTC)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for range 2 {
		a, err := p.reserve(now)
		if err != nil || !a.take(ctx, cancel, 10) || a.settle() != nil {
			t.Fatal("cannot charge", err)
		}
	}
	if _, err := p.reserve(now); err == nil {
		t.Fatal("oversold")
	}
	if _, err := p.reserve(now.Add(10 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.reserve(now); err == nil {
		t.Fatal("corrupted ledger accepted")
	}
}
func scaledPlan() plan {
	// 1 Mbit/s for 192 ms = 20 x 1200 bytes, without fractional packets.
	return plan{5, 20 * time.Millisecond, 6, 3 * time.Millisecond, 192 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond, 100 * time.Millisecond, 3}
}
func localPair(t *testing.T, p plan, limit int64) (*client, *server) {
	t.Helper()
	return testPair(t, p, limit, false)
}

func testPair(t *testing.T, p plan, limit int64, autoTLS bool) (*client, *server) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	srv := httptest.NewUnstartedServer(nil)
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	if autoTLS {
		cert, err := serverIdentity("", "", filepath.Join(t.TempDir(), "quota.json"))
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
	s := &server{p: p, udp: u}
	srv.Config.Handler = routes(ctx, s, policy{filepath.Join(t.TempDir(), "quota"), limit, limit})
	srv.StartTLS()
	t.Cleanup(func() {
		stop()
		u.Close()
		srv.Close()
		if err := s.settle(); err != nil {
			t.Error(err)
		}
	})
	var roots *x509.CertPool
	var fp string
	if autoTLS {
		fp = fingerprint(srv.Certificate())
	} else {
		roots = x509.NewCertPool()
		roots.AddCert(srv.Certificate())
	}
	c, err := newClient(ctx, addr.String(), roots, p, "", "", fp)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}
func TestEndToEnd(t *testing.T) {
	c, _ := testPair(t, scaledPlan(), 32<<30, true)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	r, err := c.run(ctx, os.Stderr)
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
	if bytes.Contains(b, []byte(c.token)) {
		t.Fatal("session secret in report")
	}
	var parsed report
	if e := json.Unmarshal(b, &parsed); e != nil {
		t.Fatal(e)
	}
	var out bytes.Buffer
	render(&out, parsed)
	if !strings.Contains(out.String(), "tcp.p95_ms") {
		t.Fatal("missing user-visible timing")
	}
	t.Logf("report=%d bytes, payload=%d, warnings=%v", len(b), r.PayloadBytes, r.Problems)
}
func TestAccessAndLimit(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 12)
	defer c.http.CloseIdleConnections()
	var env envelope
	if err := c.control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	req, _ := c.request(t.Context(), "/end")
	req.Method = http.MethodPost
	res, e := c.http.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != 403 {
		t.Fatal("accepted wrong token", res.StatusCode)
	}
	var other envelope
	if e := c.control(t.Context(), "/start", &other); e == nil {
		t.Fatal("concurrent session")
	}
	a := s.current()
	if !a.take(12) || a.take(1) || s.current() != nil {
		t.Fatal("limit did not cancel")
	}
	c.token = env.Token
	var end finalState
	if err := c.control(t.Context(), "/end", &end); err != nil || !end.Limited || end.Used != 12 {
		t.Fatal(err, end)
	}
	if e := c.control(t.Context(), "/end", &end); e == nil {
		t.Fatal("replayed token")
	}
}
