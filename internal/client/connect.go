package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/identity"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

// Set by the release build, never by an unauthenticated server response.
var releasePins string

func endpointPin(target, supplied string) (string, error) {
	for entry := range strings.SplitSeq(releasePins, ",") {
		addr, pin, ok := strings.Cut(entry, "=")
		if !ok || addr != target {
			continue
		}
		if supplied != "" && !strings.EqualFold(supplied, pin) {
			return "", errors.New("fingerprint conflicts with the trusted release pin")
		}
		return pin, nil
	}
	return supplied, nil
}

func New(ctx context.Context, target string, roots *x509.CertPool, p protocol.Plan, pin, iface, trusted string) (*benchmark.Client, error) {
	if !strings.Contains(target, ":") {
		target = net.JoinHostPort(target, protocol.DefaultPort)
	}
	host, port, err := net.SplitHostPort(target)
	if err != nil || host == "" {
		return nil, errors.New("use IPv4:PORT or HOST:PORT, e.g. 192.0.2.10:8443")
	}
	n, e := strconv.ParseUint(port, 10, 16)
	if e != nil || n == 0 || strings.ContainsAny(host, "/@#? ") {
		return nil, errors.New("invalid endpoint")
	}
	if pin == "" && net.ParseIP(host) != nil {
		pin = host
	}
	if pin == "" {
		ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, errors.New("no IPv4 endpoint")
		}
		pin = ips[0].String()
	}
	ip := net.ParseIP(pin).To4()
	if ip == nil {
		return nil, errors.New("expected an IPv4 address")
	}
	addr := net.JoinHostPort(ip.String(), port)
	cfg := &tls.Config{ServerName: host, RootCAs: roots, MinVersion: tls.VersionTLS13}
	trusted, err = endpointPin(target, trusted)
	if err != nil {
		return nil, err
	}
	if trusted != "" {
		if roots != nil {
			return nil, errors.New("choose either a trusted fingerprint or a CA, not both")
		}
		if err := identity.PinServer(cfg, trusted); err != nil {
			return nil, err
		}
	}
	d := &net.Dialer{Timeout: 5 * time.Second}
	if iface != "" {
		if err := platform.BindInterface(d, iface); err != nil {
			return nil, err
		}
	}
	tr := &http.Transport{TLSClientConfig: cfg, DisableCompression: true, ForceAttemptHTTP2: true, IdleConnTimeout: 30 * time.Second, TLSHandshakeTimeout: 8 * time.Second, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "tcp4", addr) }}
	return &benchmark.Client{Dialer: d, Addr: addr, Base: "https://" + target, TLS: cfg, Plan: p, HTTP: &http.Client{Transport: tr, Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
