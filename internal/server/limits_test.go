package server

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func TestBurstRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b bucket
		allow := func() bool { return b.allow(time.Second, 2) }
		if !allow() || !allow() || allow() {
			t.Fatal("burst was not bounded")
		}
		time.Sleep(time.Second)
		if !allow() || allow() {
			t.Fatal("expected exactly one request after one interval")
		}
	})
}

func TestIdleSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a := &session{Session: protocol.Session{Context: ctx, IP: "192.0.2.1", Token: "test", Plan: protocol.Standard}}
		mux := http.NewServeMux()
		mux.HandleFunc("POST /status", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
		g := gate{active: a, svc: &Server{Mux: mux}}
		g.watchIdle(a, cancel)
		defer a.idle.Stop()
		status := func(token string, want int) {
			t.Helper()
			r := httptest.NewRequest("POST", "https://example.org/status", nil)
			r.RemoteAddr = a.IP + ":1234"
			r.TLS.Version = tls.VersionTLS13
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			g.handler(t.Context()).ServeHTTP(w, r)
			if w.Code != want {
				t.Fatalf("status %d, want %d", w.Code, want)
			}
		}
		time.Sleep(time.Duration(a.Plan.Handshakes) * a.Plan.Interval)
		status(a.Token, 200)
		time.Sleep(idleTimeout - time.Second)
		if g.current() == nil {
			t.Fatal("active test expired")
		}
		status("wrong", 403)
		time.Sleep(time.Second)
		synctest.Wait()
		if g.current() != nil {
			t.Fatal("unauthorized request kept an idle test alive")
		}
	})
}
