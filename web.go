package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type webSample struct {
	ID, Bytes            int
	Received             int64
	Status               int
	Connections          int
	Reused               bool
	TCPMS, TLSMS, TTFBMS float64 `json:",omitempty"`
	ElapsedMS            float64
	Failure              string `json:",omitempty"`
}

type webRun struct {
	Cold       []webSample
	Reuse      *webSample  `json:",omitempty"`
	Parallel   []webSample `json:",omitempty"`
	ParallelMS float64     `json:",omitempty"`
}

// A transport may open exactly one socket. Neither reconnection after GOAWAY
// nor expansion of the pool can masquerade as a successful reuse measurement.
func (c *client) webTransport() *http.Transport {
	cfg := c.tls.Clone()
	cfg.MinVersion, cfg.MaxVersion = tls.VersionTLS13, tls.VersionTLS13
	cfg.SessionTicketsDisabled = true
	cfg.NextProtos = []string{"h2"}
	// Reject a peer without H2 before dispatching the authenticated request.
	verify := cfg.VerifyConnection
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if state.NegotiatedProtocol != "h2" || state.DidResume {
			return errors.New("expected HTTP/2 over a full TLS 1.3 handshake")
		}
		if verify != nil {
			return verify(state)
		}
		return nil
	}
	var protocols http.Protocols
	protocols.SetHTTP2(true)
	var dialed atomic.Bool
	d := c.dialer
	return &http.Transport{
		Protocols: &protocols, TLSClientConfig: cfg, TLSHandshakeTimeout: 5 * time.Second,
		DisableCompression: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			if dialed.Swap(true) {
				return nil, errors.New("original HTTP/2 connection unavailable")
			}
			return d.DialContext(ctx, "tcp4", c.addr)
		},
	}
}

func (c *client) getWeb(ctx context.Context, tr *http.Transport, id int) webSample {
	ctx, cancel := context.WithTimeout(ctx, webTimeout)
	defer cancel()
	// Trace callbacks may outlive a failed RoundTrip. Snapshot their state under
	// the same lock rather than writing into the returned sample asynchronously.
	var mu sync.Mutex
	var start, connect, handshake time.Time
	observed := webSample{ID: id, Bytes: webSize(id, c.p.HTTPSRequests)}
	trace := &httptrace.ClientTrace{
		ConnectStart: func(_, _ string) {
			mu.Lock()
			connect = time.Now()
			mu.Unlock()
		},
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				mu.Lock()
				observed.TCPMS = milliseconds(time.Since(connect))
				mu.Unlock()
			}
		},
		TLSHandshakeStart: func() {
			mu.Lock()
			handshake = time.Now()
			mu.Unlock()
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err == nil {
				mu.Lock()
				observed.TLSMS = milliseconds(time.Since(handshake))
				mu.Unlock()
			}
		},
		GotConn: func(info httptrace.GotConnInfo) {
			mu.Lock()
			observed.Connections++
			observed.Reused = info.Reused
			mu.Unlock()
		},
		GotFirstResponseByte: func() {
			mu.Lock()
			observed.TTFBMS = milliseconds(time.Since(start))
			mu.Unlock()
		},
	}
	req, err := c.request(httptrace.WithClientTrace(ctx, trace), "/web/"+strconv.Itoa(id))
	if err != nil {
		observed.Failure = err.Error()
		return observed
	}
	req.Header.Set("Cache-Control", "no-store, no-transform")
	start = time.Now()
	resp, err := tr.RoundTrip(req) // no redirects
	mu.Lock()
	s := observed
	mu.Unlock()
	if err != nil {
		s.Failure = err.Error()
	} else {
		defer resp.Body.Close()
		s.Status = resp.StatusCode
		switch {
		case resp.StatusCode != http.StatusOK:
			s.Failure = resp.Status
		case resp.ProtoMajor != 2:
			s.Failure = "expected HTTP/2 response"
		case s.Connections != 1 || s.Reused != (id >= c.p.HTTPSRequests):
			s.Failure = "unexpected connection reuse or retry"
		case s.TTFBMS == 0 || !s.Reused && (s.TCPMS == 0 || s.TLSMS == 0):
			s.Failure = "missing HTTP timing event"
		case resp.ContentLength != int64(s.Bytes) || resp.Header.Get("Content-Encoding") != "" || resp.Uncompressed:
			s.Failure = "unexpected resource size or encoding"
		default:
			s.Received, err = io.Copy(io.Discard, resp.Body)
			if err != nil {
				s.Failure = err.Error()
			} else if s.Received != int64(s.Bytes) {
				s.Failure = "incomplete resource"
			}
		}
	}
	s.ElapsedMS = milliseconds(time.Since(start))
	return s
}

func (c *client) measureWeb(ctx context.Context) (result, error) {
	n := c.p.HTTPSRequests
	c.progress.begin("[4/4] HTTPS cold connections", n)
	raw := webRun{Cold: make([]webSample, 0, n)}
	var tr *http.Transport
	for i := range n {
		if ctx.Err() != nil {
			return raw.report(), ctx.Err()
		}
		tr = c.webTransport()
		s := c.getWeb(ctx, tr, i)
		raw.Cold = append(raw.Cold, s)
		c.progress.completed(s.Failure != "")
		if i+1 < n {
			tr.CloseIdleConnections()
		} else {
			defer tr.CloseIdleConnections()
		}
		if s.Status == http.StatusForbidden || s.Status == http.StatusTooManyRequests || s.Status == http.StatusUnauthorized {
			return raw.report(), responseError(s.Status, s.Failure)
		}
	}
	// Retain the final independent connection as the only warm connection.
	if ctx.Err() != nil {
		return raw.report(), ctx.Err()
	}
	if n == 0 || raw.Cold[n-1].Failure != "" {
		return raw.report(), errors.New("no warm connection for HTTP/2 page load")
	}
	c.progress.begin("[4/4] HTTP/2 connection reuse", 0)
	probe := c.getWeb(ctx, tr, n)
	raw.Reuse = &probe
	if ctx.Err() != nil {
		return raw.report(), ctx.Err()
	}
	if probe.Failure != "" {
		return raw.report(), responseError(probe.Status, fmt.Sprintf("HTTP/2 reuse: %s", probe.Failure))
	}
	c.progress.begin("[4/4] HTTP/2 parallel load", webParallel)
	raw.Parallel = make([]webSample, webParallel)
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range raw.Parallel {
		group.Go(func() {
			<-start
			raw.Parallel[i] = c.getWeb(ctx, tr, n+1+i)
			c.progress.completed(raw.Parallel[i].Failure != "")
		})
	}
	t0 := time.Now()
	close(start)
	group.Wait()
	raw.ParallelMS = milliseconds(time.Since(t0))
	r := raw.report()
	if ctx.Err() != nil {
		return r, ctx.Err()
	}
	if r.Metrics["parallel.failures"] > 0 {
		for _, s := range raw.Parallel {
			if s.Status == http.StatusForbidden || s.Status == http.StatusTooManyRequests || s.Status == http.StatusUnauthorized {
				return r, responseError(s.Status, s.Failure)
			}
		}
		return r, errors.New("incomplete HTTP/2 page load")
	}
	return r, nil
}

func webQuantiles(m map[string]float64, key string, values []float64) {
	if len(values) == 0 {
		return
	}
	slices.Sort(values)
	for _, p := range []int{50, 95, 99} {
		m[fmt.Sprintf("%s.p%d_ms", key, p)] = values[(len(values)*p-1)/100]
	}
}

func webStats(m map[string]float64, prefix string, samples []webSample) {
	if len(samples) == 0 {
		return
	}
	var tcp, tlsTime, first, complete []float64
	var bySize [3][]float64
	for _, s := range samples {
		if s.Failure != "" {
			continue
		}
		if !s.Reused {
			tcp = append(tcp, s.TCPMS)
			tlsTime = append(tlsTime, s.TLSMS)
			bySize[s.ID%3] = append(bySize[s.ID%3], s.ElapsedMS)
		}
		first = append(first, s.TTFBMS)
		complete = append(complete, s.ElapsedMS)
	}
	failed := float64(len(samples) - len(complete))
	m[prefix+".attempts"] = float64(len(samples))
	m[prefix+".failures"] = failed
	m[prefix+".failure_pct"] = 100 * failed / float64(len(samples))
	webQuantiles(m, prefix+".tcp", tcp)
	webQuantiles(m, prefix+".tls", tlsTime)
	webQuantiles(m, prefix+".ttfb", first)
	webQuantiles(m, prefix+".complete", complete)
	for i, size := range []string{"10kib", "100kib", "1mib"} {
		webQuantiles(m, prefix+"."+size+".complete", bySize[i])
	}
}

func (w webRun) report() result {
	r := newResult()
	r.Raw = w
	m := r.Metrics
	webStats(m, "cold", w.Cold)
	if w.Reuse != nil {
		m["reuse.success"] = 0
		if w.Reuse.Failure == "" {
			m["reuse.success"] = 1
			m["reuse.ttfb_ms"] = w.Reuse.TTFBMS
			m["reuse.complete_ms"] = w.Reuse.ElapsedMS
		}
	}
	webStats(m, "parallel", w.Parallel)
	if len(w.Parallel) == webParallel && m["parallel.failures"] == 0 {
		m["parallel.load_ms"] = w.ParallelMS
	}
	return r
}
