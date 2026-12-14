package main

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAutomaticIdentity(t *testing.T) {
	state := filepath.Join(t.TempDir(), "quota.json")
	create := func() (tls.Certificate, string) {
		identity, err := serverIdentity("", "", state)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(identity.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		return identity, fingerprint(leaf)
	}
	_, pin := create()
	cert, again := create()
	if again != pin {
		t.Fatal("identity changed after restart")
	}
	if err := os.WriteFile(state+".key", []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := serverIdentity("", "", state); err == nil {
		t.Fatal("silently replaced a damaged identity")
	}
	var hits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.Write([]byte("true")) }))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2", "http/1.1"}}
	srv.StartTLS()
	defer srv.Close()
	target := srv.Listener.Addr().String()
	for _, bad := range []string{"", strings.Repeat("0", 64)} {
		c, err := newClient(t.Context(), target, nil, standard, "", "", bad)
		if err != nil {
			t.Fatal(err)
		}
		var active bool
		if c.control(t.Context(), "/status", &active) == nil {
			t.Fatal("untrusted control connection")
		}
		if conn, err := c.openBulk(t.Context(), 0, 0); err == nil {
			conn.Close()
			t.Fatal("untrusted bulk connection")
		}
		tr := c.webTransport()
		c.getWeb(t.Context(), tr, 0)
		tr.CloseIdleConnections()
		c.http.CloseIdleConnections()
	}
	if hits.Load() != 0 {
		t.Fatal("request reached an untrusted server")
	}
	c, err := newClient(t.Context(), target, nil, standard, "", "", pin)
	if err != nil {
		t.Fatal(err)
	}
	defer c.http.CloseIdleConnections()
	var ok bool
	if err := c.control(t.Context(), "/status", &ok); err != nil || !ok {
		t.Fatal("pinned TLS failed after restart", err)
	}
}

func TestReleaseTrust(t *testing.T) {
	old := releasePins
	defer func() { releasePins = old }()
	fp := strings.Repeat("a", 64)
	releasePins = "192.0.2.10:8443=" + fp
	c, err := newClient(t.Context(), "192.0.2.10", nil, standard, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != "192.0.2.10:8443" || c.tls.VerifyConnection == nil {
		t.Fatal("missing implicit trust for the default endpoint")
	}
	other, err := newClient(t.Context(), "192.0.2.10:443", nil, standard, "", "", "")
	if err != nil || other.tls.InsecureSkipVerify {
		t.Fatal("trust leaked to another port", err)
	}
	if _, err = newClient(t.Context(), "192.0.2.10", nil, standard, "", "", strings.Repeat("b", 64)); err == nil {
		t.Fatal("overrode a release pin")
	}
	if _, err = newClient(t.Context(), "192.0.2.11", nil, standard, "", "", "invalid"); err == nil {
		t.Fatal("accepted invalid fingerprint")
	}
}
