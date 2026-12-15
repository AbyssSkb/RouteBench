package client

import (
	"crypto/tls"
	"io"
	"net/http"
	"strconv"
	"testing"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/https"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func TestWebResourceQuota(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), https.SmallSize+https.MediumSize-1)
	defer c.HTTP.CloseIdleConnections()
	var env protocol.Envelope
	if err := c.Control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.Token = env.Token
	get := func(path string, want int) {
		t.Helper()
		req, err := c.Request(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept-Encoding", "gzip")
		res, err := c.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		n, err := io.Copy(io.Discard, res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s: status %d, error %v", path, res.StatusCode, err)
		}
		if want == http.StatusOK && (n != https.SmallSize || res.Header.Get("Content-Encoding") != "" || res.Header.Get("Cache-Control") != "no-store, no-transform") {
			t.Fatalf("resource: %d bytes, headers %v", n, res.Header)
		}
	}
	get("/web/-1", http.StatusNotFound)
	get("/web/"+strconv.Itoa(c.Plan.HTTPSRequests+1+https.ParallelRequests), http.StatusNotFound)
	get("/web/0", http.StatusOK)
	get("/web/0?cache-bust=1", http.StatusConflict)
	get("/web/1", http.StatusTooManyRequests)
	var end protocol.FinalState
	if err := c.Control(t.Context(), "/end", &end); err != nil || !end.Limited || end.Used != https.SmallSize {
		t.Fatalf("invalid reservation accounting: %+v, %v", end, err)
	}
}

func TestWebTruncationNotFastCompletion(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 8<<20)
	defer c.HTTP.CloseIdleConnections()
	var env protocol.Envelope
	if err := c.Control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.Token = env.Token
	// The HTTP authority is deliberately not dialable. Only the pinned address works.
	c.Base = "https://127.0.0.1:0"
	c.TLS = c.TLS.Clone()
	c.TLS.NextProtos = []string{"http/1.1"}
	c.TLS.ClientSessionCache = tls.NewLRUClientSessionCache(1)
	short := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(https.MediumSize))
		w.Write([]byte("truncated"))
	}
	s.Mux.HandleFunc("GET /web/1", short)
	s.Mux.HandleFunc("GET /web/"+strconv.Itoa(c.Plan.HTTPSRequests+1), short)
	r, err := https.Measure(t.Context(), c)
	m := r.Metrics
	if err == nil || m["cold.failures"] != 1 || m["parallel.failures"] != 1 || m["reuse.success"] != 1 {
		t.Fatalf("incorrect request accounting: %v, %v", m, err)
	}
	if _, ok := m["cold.100kib.complete.p50_ms"]; ok {
		t.Fatal("truncated cold download contributed a latency")
	}
	if _, ok := m["parallel.load_time_ms"]; ok {
		t.Fatal("reported page completion despite missing resource")
	}
	if c.TLS.NextProtos[0] != "http/1.1" || c.TLS.SessionTicketsDisabled {
		t.Fatal("mutated shared TLS configuration")
	}
}

func TestWebRejectsWrongCertificateName(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), 8<<20)
	c.TLS.ServerName = "wrong.invalid"
	r, err := https.Measure(t.Context(), c)
	if err == nil || r.Metrics["cold.failure_pct"] != 100 {
		t.Fatalf("unexpected success with an invalid TLS name: %v", r.Metrics)
	}
}
