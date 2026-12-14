package main

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

const version = "0.2.0"
const defaultPort = "8443"
const protocol = "routebench/1"

type plan struct {
	Handshakes                             int
	Interval                               time.Duration
	UDPPackets                             int // per size per direction
	UDPTick, StepTime, Warmup, Window, Bin time.Duration
	HTTPSRequests                          int
}

var standard = plan{300, 500 * time.Millisecond, 2000, 20 * time.Millisecond, 5 * time.Second, 3 * time.Second, 20 * time.Second, time.Second, 30}

type result struct {
	Failure  string             `json:",omitempty"`
	Metrics  map[string]float64 // ASCII dot-separated names, suffix units _ms _pct _mbps etc.; omit unavailable
	Raw      any
	Warnings []string `json:",omitempty"`
}

func newResult() result { return result{Metrics: make(map[string]float64)} }

type client struct {
	dialer   *net.Dialer
	progress *progress
	onLoad   func(stage string, start, end time.Time)
	addr     string       // numeric host:port; same for TLS and UDP
	base     string       // https://hostname:port
	tls      *tls.Config  // cloned before modification
	http     *http.Client // TLS1.3+HTTP2 pinned to addr, no redirects
	token    string       // 32 lowercase hex digits
	p        plan
}

func (c *client) request(ctx context.Context, path string) (*http.Request, error) {
	r, e := http.NewRequestWithContext(ctx, "GET", c.base+path, nil)
	if e == nil {
		r.Header.Set("Authorization", "Bearer "+c.token)
	}
	return r, e
}

type session struct {
	ctx   context.Context
	token string
	ip    string
	p     plan
	take  func(int64) bool // thread safe, reserve measured payload before sending/receiving; false cancels session
	udp   *udpState
	bulk  *bulkState
}

type server struct {
	settle  func() error
	mux     *http.ServeMux // protected by bearer + source IP; no need to authenticate again
	p       plan
	current func() *session // nil if no live session
	udp     *net.UDPConn    // one IPv4 socket owned and read by UDP module
}
