package client

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/https"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/throughput"
	"github.com/AbyssSkb/RouteBench/internal/identity"
)

func TestAutomaticIdentity(t *testing.T) {
	state := filepath.Join(t.TempDir(), "quota.json")
	create := func() *x509.Certificate {
		t.Helper()
		pair, err := identity.ServerCertificate("", "", state)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		return leaf
	}
	first, again := create(), create()
	if !bytes.Equal(first.RawSubjectPublicKeyInfo, again.RawSubjectPublicKeyInfo) {
		t.Fatal("identity changed after restart")
	}
	if err := os.WriteFile(state+".key", []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := identity.ServerCertificate("", "", state); err == nil {
		t.Fatal("silently replaced a damaged identity")
	}
}

func TestExplicitCARejectsUntrustedServer(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("true"))
	}))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	srv.StartTLS()
	defer srv.Close()
	c, err := New(t.Context(), srv.Listener.Addr().String(), x509.NewCertPool(), scaledPlan(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.HTTP.CloseIdleConnections()
	var active bool
	if c.Control(t.Context(), "/status", &active) == nil {
		t.Fatal("untrusted control connection")
	}
	if conn, err := throughput.OpenStream(t.Context(), c, 0, 0); err == nil {
		conn.Close()
		t.Fatal("untrusted throughput connection")
	}
	https.Measure(t.Context(), c)
	if hits.Load() != 0 {
		t.Fatal("request reached an untrusted server")
	}
}
