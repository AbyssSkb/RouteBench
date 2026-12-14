package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/https"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/throughput"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/identity"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

// Set by the release builder to the versioned download URL.
var releaseBase string

type Server struct {
	Plan    protocol.Plan
	UDP     *net.UDPConn
	Mux     *http.ServeMux
	Current func() *protocol.Session
	Settle  func() error
}

func Routes(ctx context.Context, s *Server, p Policy) http.Handler {
	g := &gate{svc: s, budget: p}
	s.Current = func() *protocol.Session {
		if a := g.current(); a != nil {
			return &a.Session
		}
		return nil
	}
	s.Settle = func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active == nil {
			return nil
		}
		g.cancel()
		g.active = nil
		return g.account.settle()
	}
	s.Mux = http.NewServeMux()
	s.Mux.HandleFunc("POST /status", func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(true) })
	udp.Register(ctx, s.Mux, s.UDP, func() *udp.State {
		if a := g.current(); a != nil {
			return &a.udp
		}
		return nil
	})
	throughput.Register(s.Mux, func() *throughput.State {
		if a := g.current(); a != nil {
			return &a.bulk
		}
		return nil
	})
	https.Register(s.Mux, s.Plan, s.Current)
	return g.handler(ctx)
}

func Serve(ctx context.Context, addr, cert, key string, p Policy) error {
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
	certPair, err := identity.ServerCertificate(cert, key, p.File)
	if err != nil {
		return fmt.Errorf("server identity: %w", err)
	}
	leaf, err := x509.ParseCertificate(certPair.Certificate[0])
	if err != nil {
		return err
	}
	s := &Server{Plan: protocol.Standard, UDP: u}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certPair}}
	srv := &http.Server{Handler: Routes(ctx, s, p), TLSConfig: cfg, ReadHeaderTimeout: 6 * time.Second, ReadTimeout: 100 * time.Second, WriteTimeout: 100 * time.Second, IdleTimeout: 35 * time.Second, MaxHeaderBytes: 16384, ErrorLog: log.New(io.Discard, "", 0)}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	fmt.Fprintln(os.Stderr, "RouteBench", protocol.Version, protocol.Name, "TLS TCP + UDP", a)
	fp := identity.Fingerprint(leaf)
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
	return errors.Join(err, s.Settle())
}
