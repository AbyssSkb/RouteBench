package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const sessionTTL = 15 * time.Minute

type ledger struct {
	Day      string
	Reserved int64
}
type policy struct {
	File          string
	PerRun, Daily int64
}

// Only one session owns the ledger at a time. Persist an upper bound ahead
// of traffic, then replace it with usage on close. A crash costs <128 MiB
// of unused credit, without a synchronous disk write for every TCP block.
const quotaBlock int64 = 128 << 20

type account struct {
	mu                sync.Mutex
	p                 policy
	l                 ledger
	base, limit, used int64
	limited, closed   bool
	err               error
}

func (p policy) reserve(now time.Time) (*account, error) {
	l := ledger{}
	b, err := os.ReadFile(p.File)
	if err == nil {
		if json.Unmarshal(b, &l) != nil || l.Day == "" || l.Reserved < 0 {
			return nil, errors.New("quota state invalid")
		}
	} else if !os.IsNotExist(err) {
		return nil, errors.New("quota state unreadable")
	}
	day := now.UTC().Format(time.DateOnly)
	if l.Day > day {
		return nil, errors.New("clock moved backwards")
	}
	if l.Day != day {
		l.Day = day
		l.Reserved = 0
	}
	if p.PerRun <= 0 || l.Reserved >= p.Daily {
		return nil, errors.New("daily payload budget exhausted")
	}
	return &account{p: p, l: l, base: l.Reserved, limit: min(p.PerRun, p.Daily-l.Reserved)}, nil
}

func (a *account) take(ctx context.Context, cancel context.CancelFunc, n int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || ctx.Err() != nil {
		return false
	}
	if n < 0 || n > a.limit-a.used {
		a.limited = true
		cancel()
		return false
	}
	next := a.used + n
	if next > a.l.Reserved-a.base {
		a.l.Reserved = a.base + next + min(quotaBlock-1, a.limit-next)
		if err := a.p.save(a.l); err != nil {
			a.err = err
			cancel()
			return false
		}
	}
	a.used = next
	return true
}

// Called under gate.mu before a successor can use the same quota file.
func (a *account) settle() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed {
		a.closed = true
		if a.err == nil && a.l.Reserved != a.base+a.used {
			a.l.Reserved = a.base + a.used
			a.err = a.p.save(a.l)
		}
	}
	return a.err
}

func (p policy) save(l ledger) error {
	f, err := os.CreateTemp(filepath.Dir(p.File), ".routebench-*")
	if err != nil {
		return errors.New("cannot create quota state")
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(l)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil || os.Rename(f.Name(), p.File) != nil {
		return errors.New("cannot persist quota state")
	}
	return nil
}

type envelope struct {
	Token, Version, Protocol, Peer string
	Plan                           plan
	Limit                          int64
	Environment                    environment
}
type finalState struct {
	Used        int64
	Environment environment
	Limited     bool
}
type gate struct {
	mu       sync.Mutex
	svc      *server
	budget   policy
	active   *session
	cancel   context.CancelFunc
	inflight int
	account  *account
	monitor  *monitor
}

func (g *gate) currentLocked() *session {
	if g.active != nil && g.active.ctx.Err() == nil {
		return g.active
	}
	return nil
}
func (g *gate) current() *session { g.mu.Lock(); defer g.mu.Unlock(); return g.currentLocked() }
func (g *gate) admit(parent context.Context, ip string) (envelope, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.currentLocked() != nil || g.inflight > 0 {
		return envelope{}, errors.New("server busy")
	}
	if g.active != nil {
		if err := g.account.settle(); err != nil {
			return envelope{}, err
		}
	}
	account, err := g.budget.reserve(time.Now())
	if err != nil {
		return envelope{}, err
	}
	var key [16]byte
	rand.Read(key[:])
	ctx, cancel := context.WithTimeout(parent, sessionTTL)
	take := func(n int64) bool { return account.take(ctx, cancel, n) }
	a := &session{ctx: ctx, token: hex.EncodeToString(key[:]), ip: ip, p: g.svc.p, take: take, udp: &udpState{}, bulk: &bulkState{}}
	// Revoke the session if the server itself changes route or is suspended.
	g.active = a
	g.cancel = cancel
	g.account = account
	context.AfterFunc(ctx, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active == a {
			if err := account.settle(); err != nil {
				log.Printf("quota settlement: %v", err)
			}
		}
	})
	g.monitor = observe(ctx, ip, &net.Dialer{})
	g.monitor.mu.Lock()
	g.monitor.stop = func(error) { cancel() }
	g.monitor.mu.Unlock()
	return envelope{a.token, version, protocol, ip, a.p, account.limit, g.monitor.snapshot()}, nil
}

func (g *gate) handler(ctx context.Context) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 {
			http.Error(w, "TLS 1.3 required", 400)
			return
		}
		if r.URL.Path == "/start" {
			if r.Method != "POST" || r.Header.Get("RouteBench") != protocol || r.ProtoMajor != 2 {
				http.Error(w, "protocol mismatch", 400)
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
		if a == nil || a.ip != ip || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.token)) != 1 {
			g.mu.Unlock()
			http.Error(w, "invalid session or source changed", 403)
			return
		}
		if r.URL.Path == "/end" && r.Method == "POST" {
			g.cancel()
			err := g.account.settle()
			state := finalState{g.account.used, g.monitor.snapshot(), g.account.limited}
			g.active = nil
			g.mu.Unlock()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			json.NewEncoder(w).Encode(state)
			return
		}
		if a.ctx.Err() != nil || g.inflight >= 64 {
			g.mu.Unlock()
			http.Error(w, "session expired or limited", 429)
			return
		}
		g.inflight++
		g.mu.Unlock()
		defer func() { g.mu.Lock(); g.inflight--; g.mu.Unlock() }()
		reqCtx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(a.ctx, cancel)
		defer stop()
		g.svc.mux.ServeHTTP(w, r.WithContext(reqCtx))
	})
}
func routes(ctx context.Context, s *server, p policy) http.Handler {
	g := &gate{svc: s, budget: p}
	s.current = g.current
	s.settle = func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active == nil {
			return nil
		}
		g.cancel()
		g.active = nil
		return g.account.settle()
	}
	s.mux = http.NewServeMux()
	s.mux.HandleFunc("POST /status", func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(true) })
	s.registerUDP(ctx)
	s.registerBulk()
	s.registerWeb()
	return g.handler(ctx)
}
func serve(ctx context.Context, addr, cert, key string, p policy) error {
	l, err := net.Listen("tcp4", addr)
	if err != nil {
		return err
	}
	defer l.Close()
	a := l.Addr().(*net.TCPAddr)
	u, err := net.ListenUDP("udp4", &net.UDPAddr{IP: a.IP, Port: a.Port})
	if err != nil {
		return err
	}
	defer u.Close()
	identity, err := serverIdentity(cert, key, p.File)
	if err != nil {
		return fmt.Errorf("server identity: %w", err)
	}
	leaf, err := x509.ParseCertificate(identity.Certificate[0])
	if err != nil {
		return err
	}
	s := &server{p: standard, udp: u}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{identity}}
	srv := &http.Server{Handler: routes(ctx, s, p), TLSConfig: cfg, ReadHeaderTimeout: 6 * time.Second, ReadTimeout: 100 * time.Second, WriteTimeout: 100 * time.Second, IdleTimeout: 35 * time.Second, MaxHeaderBytes: 16384, ErrorLog: log.New(io.Discard, "", 0)}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	fmt.Fprintln(os.Stderr, "RouteBench", version, protocol, "TLS TCP + UDP", a)
	fp := fingerprint(leaf)
	fmt.Fprintln(os.Stderr, "Public key SHA-256:", fp)
	host := a.IP.String()
	if a.IP.IsUnspecified() {
		host = "VPS_IP"
	}
	target := net.JoinHostPort(host, strconv.Itoa(a.Port))
	if releaseBase != "" {
		fmt.Fprintf(os.Stderr, "Client: curl -fsSL '%s/routebench.sh' | sh -s -- %s %s\n", releaseBase, target, fp)
	} else {
		fmt.Fprintf(os.Stderr, "Client: routebench run -fingerprint %s %s\n", fp, target)
	}
	err = srv.ServeTLS(l, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, s.settle())
}
