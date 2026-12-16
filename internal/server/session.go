package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/throughput"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

// Each admission owns fresh state. No test can replay another session's slots.
type session struct {
	protocol.Session
	udp         udp.State
	transfer    throughput.State
	idle        *time.Timer
	lastRequest time.Time
}

type gate struct {
	mu       sync.Mutex
	svc      *Server
	budget   Policy
	active   *session
	cancel   context.CancelFunc
	inflight int
	account  *account
	monitor  *platform.Monitor
	requests bucket
	starts   bucket
}

func (g *gate) currentLocked() *session {
	if g.active != nil && g.active.Context.Err() == nil {
		return g.active
	}
	return nil
}
func (g *gate) current() *session { g.mu.Lock(); defer g.mu.Unlock(); return g.currentLocked() }

const idleTimeout = 90 * time.Second

// The initial TCP phase opens raw sockets without HTTP requests. Allow that
// phase to finish before applying the normal control-plane idle deadline.
func (g *gate) watchIdle(a *session, cancel context.CancelFunc) {
	initial := time.Duration(a.Plan.Handshakes)*a.Plan.Interval + 30*time.Second
	a.lastRequest = time.Now()
	a.idle = time.AfterFunc(max(idleTimeout, initial), func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.currentLocked() != a {
			return
		}
		if remaining := idleTimeout - time.Since(a.lastRequest); remaining > 0 {
			a.idle.Reset(remaining)
			return
		}
		cancel()
	})
}

func (g *gate) admit(parent context.Context, ip string) (protocol.Envelope, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.currentLocked() != nil || g.inflight > 0 {
		return protocol.Envelope{}, errors.New("server busy")
	}
	if g.active != nil {
		if err := g.account.settle(); err != nil {
			return protocol.Envelope{}, err
		}
	}
	account, err := g.budget.reserve(time.Now())
	if err != nil {
		return protocol.Envelope{}, err
	}
	var key [16]byte
	rand.Read(key[:])
	ctx, cancel := context.WithTimeout(parent, protocol.SessionTTL)
	take := func(n int64) bool { return account.take(ctx, cancel, n) }
	a := &session{Session: protocol.Session{Context: ctx, Token: hex.EncodeToString(key[:]), IP: ip, Plan: g.svc.Plan, Take: take}}
	a.udp.Session = &a.Session
	a.transfer.Session = &a.Session
	// Revoke the session if the server itself changes route or is suspended.
	g.active = a
	g.cancel = cancel
	g.account = account
	g.watchIdle(a, cancel)
	context.AfterFunc(ctx, func() {
		a.idle.Stop()
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active == a {
			if err := account.settle(); err != nil {
				log.Printf("quota settlement: %v", err)
			}
		}
	})
	g.monitor = platform.Observe(ctx, ip, &net.Dialer{}, func(error) { cancel() })
	return protocol.Envelope{Token: a.Token, Version: protocol.Version, Protocol: protocol.Name, Peer: ip, Plan: a.Plan, Limit: account.limit, Environment: g.monitor.Snapshot()}, nil
}

func (g *gate) handler(ctx context.Context) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !g.requests.allow(time.Second/128, 256) {
			http.Error(w, "request rate exceeded", http.StatusTooManyRequests)
			return
		}
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 {
			http.Error(w, "TLS 1.3 required", 400)
			return
		}
		if r.URL.Path == "/start" {
			if r.Method != "POST" || r.Header.Get("RouteBench") != protocol.Name || r.ProtoMajor != 2 {
				http.Error(w, "protocol mismatch", 400)
				return
			}
			if !g.starts.allow(5*time.Second, 4) {
				http.Error(w, "too many test starts", http.StatusTooManyRequests)
				return
			}
			env, err := g.admit(ctx, ip)
			if err != nil {
				http.Error(w, err.Error(), 429)
				return
			}
			json.NewEncoder(w).Encode(env)
			return
		}
		g.mu.Lock()
		a := g.active
		if a == nil || a.IP != ip || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.Token)) != 1 {
			g.mu.Unlock()
			http.Error(w, "invalid session or source changed", 403)
			return
		}
		if r.URL.Path == "/end" && r.Method == "POST" {
			g.cancel()
			err := g.account.settle()
			state := protocol.FinalState{Used: g.account.used, Environment: g.monitor.Snapshot(), Limited: g.account.limited}
			g.active = nil
			g.mu.Unlock()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			state.UDP = a.udp.Traces()
			json.NewEncoder(w).Encode(state)
			return
		}
		// A quota stop cancels the data sockets. The authenticated client
		// can still retrieve the recorded cause before settling the session.
		failure := r.Method == "POST" && r.ProtoMajor == 2 && r.URL.Path == "/bulk/failure"
		if (!failure && a.Context.Err() != nil) || g.inflight >= 64 {
			g.mu.Unlock()
			http.Error(w, "session expired or limited", 429)
			return
		}
		if !failure {
			a.lastRequest = time.Now()
		}
		g.inflight++
		g.mu.Unlock()
		defer func() { g.mu.Lock(); g.inflight--; g.mu.Unlock() }()
		if failure {
			a.transfer.ServeFailure(w, r)
			return
		}
		reqCtx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(a.Context, cancel)
		defer stop()
		g.svc.Mux.ServeHTTP(w, r.WithContext(reqCtx))
	})
}
