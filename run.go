package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

var errSessionRejected = errors.New("session rejected")

func responseError(code int, detail string) error {
	if code == http.StatusForbidden || code == http.StatusTooManyRequests || code == http.StatusUnauthorized {
		return fmt.Errorf("%w: %s", errSessionRejected, detail)
	}
	return errors.New(detail)
}

type report struct {
	Protocol, ClientVersion, ServerVersion string
	Target, Endpoint, SourceID             string
	Plan                                   plan
	Started, Finished                      time.Time
	Status                                 string
	LimitBytes, PayloadBytes               int64
	Client, Server                         environment
	Phases                                 map[string]result
	Problems                               []string
}

func newClient(ctx context.Context, target string, roots *x509.CertPool, p plan, pin, iface, trusted string) (*client, error) {
	if !strings.Contains(target, ":") {
		target = net.JoinHostPort(target, defaultPort)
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
		if err := pinServer(cfg, trusted); err != nil {
			return nil, err
		}
	}
	d := &net.Dialer{Timeout: 5 * time.Second}
	if iface != "" {
		if err := bindInterface(d, iface); err != nil {
			return nil, err
		}
	}
	tr := &http.Transport{TLSClientConfig: cfg, DisableCompression: true, ForceAttemptHTTP2: true, IdleConnTimeout: 30 * time.Second, TLSHandshakeTimeout: 8 * time.Second, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "tcp4", addr) }}
	return &client{dialer: d, addr: addr, base: "https://" + target, tls: cfg, p: p, http: &http.Client{Transport: tr, Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *client) dialUDP(ctx context.Context, addr *net.UDPAddr) (*net.UDPConn, error) {
	conn, err := c.dialer.DialContext(ctx, "udp4", addr.String())
	if err != nil {
		return nil, err
	}
	return conn.(*net.UDPConn), nil
}
func (c *client) control(ctx context.Context, path string, out any) error {
	req, err := c.request(ctx, path)
	if err != nil {
		return err
	}
	req.Method = "POST"
	req.Header.Set("RouteBench", protocol)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.ProtoMajor != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 160))
		return responseError(resp.StatusCode, fmt.Sprintf("%s: %s %q", path, resp.Status, body))
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(out)
}

func (c *client) run(parent context.Context, log io.Writer) (r report, err error) {
	ctx, stop := context.WithTimeout(parent, sessionTTL)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer c.http.CloseIdleConnections()
	r = report{Protocol: protocol, ClientVersion: version, Target: c.base, Endpoint: c.addr, Started: time.Now().UTC(), Status: "incomplete", Plan: c.p, Phases: make(map[string]result)}
	defer func() {
		r.Finished = time.Now().UTC()
		if err != nil {
			r.Problems = append(r.Problems, err.Error())
		}
	}()
	p := startProgress(log)
	c.progress = p
	defer func() { p.close(); c.progress = nil }()
	p.begin("Starting TLS session with "+c.addr, 0)
	var env envelope
	if err = c.control(ctx, "/start", &env); err != nil {
		return
	}
	if _, e := hex.DecodeString(env.Token); e != nil || len(env.Token) != 32 {
		return r, errors.New("invalid session token")
	}
	c.token = env.Token
	r.ServerVersion = env.Version
	r.LimitBytes = env.Limit
	r.Server = env.Environment
	r.SourceID = fmt.Sprintf("%x", sha256.Sum256([]byte(env.Peer)))[:16]
	peer, _, _ := net.SplitHostPort(c.addr)
	m := observe(ctx, peer, c.dialer)
	m.mu.Lock()
	m.stop = cancel
	m.mu.Unlock()
	partial := false
	defer func() {
		p.begin("Closing session · checking payload usage", 0)
		end, cancelEnd := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelEnd()
		var final finalState
		if e := c.control(end, "/end", &final); e != nil {
			err = errors.Join(err, e)
		} else {
			r.PayloadBytes = final.Used
			r.Server = final.Environment
			if final.Limited || final.Used > r.LimitBytes {
				err = errors.Join(err, errors.New("payload budget exhausted"))
			}
		}
		r.Client = m.snapshot()
		if cause := context.Cause(ctx); cause != nil {
			err = errors.Join(err, cause)
		}
		for _, e := range []environment{r.Client, r.Server} {
			if hasFlag(e.Flags, "route changed or clock/scheduler discontinuity") {
				err = errors.Join(err, errors.New("route or clock discontinuity"))
			}
		}
		if err == nil {
			r.Status = "complete"
			if len(r.Problems) > 0 || len(r.Server.Flags)+len(r.Client.Flags) > 0 {
				r.Status = "flagged"
			}
			if partial {
				r.Status = "partial"
			}
		}
	}()
	if env.Protocol != protocol || env.Plan != c.p || env.Version != version {
		return r, errors.New("incompatible server version or test plan")
	}
	p.note("%s → %s  %s  payload limit: %.2f GiB", c.base, c.addr, protocol, float64(env.Limit)/(1<<30))
	p.begin("Checking background traffic", 0)
	// Give both hosts one quiet interval for background traffic counters.
	select {
	case <-ctx.Done():
		return r, ctx.Err()
	case <-time.After(1200 * time.Millisecond):
	}
	phases := []struct {
		name    string
		measure func(context.Context) (result, error)
	}{{"tcp", c.measureHandshake}, {"udp", c.measureUDP}, {"bulk", c.measureLoaded}, {"https", c.measureWeb}}
	usable := false
	for _, phase := range phases {
		if ctx.Err() != nil {
			return r, ctx.Err()
		}
		sample, e := phase.measure(ctx)
		if e == nil && len(sample.Metrics) == 0 {
			e = errors.New("no metrics")
		}
		if e != nil {
			sample.Failure = e.Error()
		}
		r.Phases[phase.name] = sample
		for _, warning := range sample.Warnings {
			r.Problems = append(r.Problems, phase.name+": "+warning)
		}
		if ctx.Err() != nil || errors.Is(e, errSessionRejected) {
			return r, errors.Join(context.Cause(ctx), e)
		}
		usable = usable || len(sample.Metrics) > 0
		if e != nil && phase.name != "https" {
			// Never continue through an expired session just because the
			// failed data socket could not convey an HTTP status.
			check, stop := context.WithTimeout(ctx, 5*time.Second)
			var active bool
			health := c.control(check, "/status", &active)
			stop()
			if errors.Is(health, errSessionRejected) {
				return r, errors.Join(e, health)
			}
		}
		if sample.Failure != "" {
			partial = true
			r.Problems = append(r.Problems, phase.name+": "+sample.Failure)
			p.note("%s: some results unavailable: %s", phase.name, sample.Failure)
			if e != nil {
				continue
			}
		}
		m := sample.Metrics
		switch phase.name {
		case "tcp":
			p.note("TCP  %d attempts · median %s · P95 %s · failure rate %s", c.p.Handshakes, metric(m, "p50_ms", " ms"), metric(m, "p95_ms", " ms"), metric(m, "failure_pct", "%"))
		case "https":
			p.note("HTTPS  median TTFB %s · parallel load %s · cold request failure rate %s", metric(m, "cold.ttfb.p50_ms", " ms"), metric(m, "parallel.load_ms", " ms"), metric(m, "cold.failure_pct", "%"))
		}
	}
	if !usable {
		return r, errors.New("all measurements failed")
	}
	return r, nil
}
func readRoots(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	data, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, errors.New("invalid CA PEM")
	}
	return pool, nil
}
