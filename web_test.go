package main

import (
	"crypto/tls"
	"io"
	"net/http"
	"strconv"
	"testing"
)

func TestWebResourceQuota(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), webSmall+webMedium-1)
	defer c.http.CloseIdleConnections()
	var env envelope
	if err := c.control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.token = env.Token
	get := func(path string, want int) {
		t.Helper()
		req, err := c.request(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept-Encoding", "gzip")
		res, err := c.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		n, err := io.Copy(io.Discard, res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s: status %d, error %v", path, res.StatusCode, err)
		}
		if want == http.StatusOK && (n != webSmall || res.Header.Get("Content-Encoding") != "" || res.Header.Get("Cache-Control") != "no-store, no-transform") {
			t.Fatalf("resource: %d bytes, headers %v", n, res.Header)
		}
	}
	get("/web/-1", http.StatusNotFound)
	get("/web/"+strconv.Itoa(c.p.HTTPSRequests+1+webParallel), http.StatusNotFound)
	get("/web/0", http.StatusOK)
	get("/web/0?cache-bust=1", http.StatusConflict)
	get("/web/1", http.StatusTooManyRequests)
	var end finalState
	if err := c.control(t.Context(), "/end", &end); err != nil || !end.Limited || end.Used != webSmall {
		t.Fatalf("invalid reservation accounting: %+v, %v", end, err)
	}
}

func TestWebTruncationNotFastCompletion(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 8<<20)
	defer c.http.CloseIdleConnections()
	var env envelope
	if err := c.control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.token = env.Token
	// The HTTP authority is deliberately not dialable. Only the pinned address works.
	c.base = "https://127.0.0.1:0"
	c.tls = c.tls.Clone()
	c.tls.NextProtos = []string{"http/1.1"}
	c.tls.ClientSessionCache = tls.NewLRUClientSessionCache(1)
	short := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(webMedium))
		w.Write([]byte("truncated"))
	}
	s.mux.HandleFunc("GET /web/1", short)
	s.mux.HandleFunc("GET /web/"+strconv.Itoa(c.p.HTTPSRequests+1), short)
	r, err := c.measureWeb(t.Context())
	m := r.Metrics
	if err == nil || m["cold.failures"] != 1 || m["parallel.failures"] != 1 || m["reuse.success"] != 1 {
		t.Fatalf("incorrect request accounting: %v, %v", m, err)
	}
	if _, ok := m["cold.100kib.complete.p50_ms"]; ok {
		t.Fatal("truncated cold download contributed a latency")
	}
	if _, ok := m["parallel.load_ms"]; ok {
		t.Fatal("reported page completion despite missing resource")
	}
	if c.tls.NextProtos[0] != "http/1.1" || c.tls.SessionTicketsDisabled {
		t.Fatal("mutated shared TLS configuration")
	}
}

func TestWebRejectsWrongCertificateName(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), 8<<20)
	c.tls.ServerName = "wrong.invalid"
	tr := c.webTransport()
	defer tr.CloseIdleConnections()
	s := c.getWeb(t.Context(), tr, 0)
	if s.Failure == "" || s.Status != 0 || s.Connections != 0 {
		t.Fatalf("HTTP request reached a server with the wrong certificate: %+v", s)
	}
}
