package https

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

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type webSample struct {
	ID          int     `json:"id"`
	Bytes       int     `json:"bytes"`
	Received    int64   `json:"received_bytes"`
	Status      int     `json:"status"`
	Connections int     `json:"connections"`
	Reused      bool    `json:"reused"`
	TCPMS       float64 `json:"tcp_ms,omitempty"`
	TLSMS       float64 `json:"tls_ms,omitempty"`
	TTFBMS      float64 `json:"ttfb_ms,omitempty"`
	ElapsedMS   float64 `json:"elapsed_ms"`
	Failure     string  `json:"failure,omitempty"`
}

type webRun struct {
	Cold       []webSample `json:"cold"`
	Reuse      *webSample  `json:"reuse,omitempty"`
	Parallel   []webSample `json:"parallel,omitempty"`
	ParallelMS float64     `json:"parallel_load_time_ms,omitempty"`
}

// A transport may open exactly one socket. Neither reconnection after GOAWAY
// nor expansion of the pool can masquerade as a successful reuse measurement.
func transport(c *benchmark.Client) *http.Transport {
	cfg := c.TLS.Clone()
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
	d := c.Dialer
	return &http.Transport{
		Protocols: &protocols, TLSClientConfig: cfg, TLSHandshakeTimeout: 5 * time.Second,
		DisableCompression: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			if dialed.Swap(true) {
				return nil, errors.New("original HTTP/2 connection unavailable")
			}
			return d.DialContext(ctx, "tcp4", c.Addr)
		},
	}
}

func getWeb(ctx context.Context, c *benchmark.Client, tr *http.Transport, id int) webSample {
	ctx, cancel := context.WithTimeout(ctx, webTimeout)
	defer cancel()
	// Trace callbacks may outlive a failed RoundTrip. Snapshot their state under
	// the same lock rather than writing into the returned sample asynchronously.
	var mu sync.Mutex
	var start, connect, handshake time.Time
	observed := webSample{ID: id, Bytes: webSize(id, c.Plan.HTTPSRequests)}
	trace := &httptrace.ClientTrace{
		ConnectStart: func(_, _ string) {
			mu.Lock()
			connect = time.Now()
			mu.Unlock()
		},
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				mu.Lock()
				observed.TCPMS = report.Milliseconds(time.Since(connect))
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
				observed.TLSMS = report.Milliseconds(time.Since(handshake))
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
			observed.TTFBMS = report.Milliseconds(time.Since(start))
			mu.Unlock()
		},
	}
	req, err := c.Request(httptrace.WithClientTrace(ctx, trace), "/web/"+strconv.Itoa(id))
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
		case s.Connections != 1 || s.Reused != (id >= c.Plan.HTTPSRequests):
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
	s.ElapsedMS = report.Milliseconds(time.Since(start))
	return s
}

func Measure(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	n := c.Plan.HTTPSRequests
	c.Progress.Begin("[3/5] HTTPS cold connections", n)
	raw := webRun{Cold: make([]webSample, 0, n)}
	var tr *http.Transport
	for i := range n {
		if ctx.Err() != nil {
			return raw.report(), ctx.Err()
		}
		tr = transport(c)
		s := getWeb(ctx, c, tr, i)
		raw.Cold = append(raw.Cold, s)
		c.Progress.Completed(s.Failure != "")
		if i+1 < n {
			tr.CloseIdleConnections()
		} else {
			defer tr.CloseIdleConnections()
		}
		if s.Status == http.StatusForbidden || s.Status == http.StatusTooManyRequests || s.Status == http.StatusUnauthorized {
			return raw.report(), protocol.ResponseError(s.Status, s.Failure)
		}
	}
	// Retain the final independent connection as the only warm connection.
	if ctx.Err() != nil {
		return raw.report(), ctx.Err()
	}
	if n == 0 || raw.Cold[n-1].Failure != "" {
		return raw.report(), errors.New("no warm connection for HTTP/2 page load")
	}
	c.Progress.Begin("[3/5] HTTP/2 connection reuse", 0)
	probe := getWeb(ctx, c, tr, n)
	raw.Reuse = &probe
	if ctx.Err() != nil {
		return raw.report(), ctx.Err()
	}
	if probe.Failure != "" {
		return raw.report(), protocol.ResponseError(probe.Status, fmt.Sprintf("HTTP/2 reuse: %s", probe.Failure))
	}
	c.Progress.Begin("[3/5] HTTP/2 parallel load", ParallelRequests)
	raw.Parallel = make([]webSample, ParallelRequests)
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range raw.Parallel {
		group.Go(func() {
			<-start
			raw.Parallel[i] = getWeb(ctx, c, tr, n+1+i)
			c.Progress.Completed(raw.Parallel[i].Failure != "")
		})
	}
	t0 := time.Now()
	close(start)
	group.Wait()
	raw.ParallelMS = report.Milliseconds(time.Since(t0))
	r := raw.report()
	if ctx.Err() != nil {
		return r, ctx.Err()
	}
	if r.Metrics["parallel.failures"] > 0 {
		for _, s := range raw.Parallel {
			if s.Status == http.StatusForbidden || s.Status == http.StatusTooManyRequests || s.Status == http.StatusUnauthorized {
				return r, protocol.ResponseError(s.Status, s.Failure)
			}
		}
		return r, errors.New("incomplete HTTP/2 page load")
	}
	return r, nil
}

func webQuantiles(m map[string]float64, key string, values []float64, percentiles []int) {
	if len(values) == 0 {
		return
	}
	slices.Sort(values)
	for _, p := range percentiles {
		m[fmt.Sprintf("%s.p%d_ms", key, p)] = values[(len(values)*p-1)/100]
	}
}

func webStats(m map[string]float64, prefix string, samples []webSample, percentiles ...int) {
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
	webQuantiles(m, prefix+".tcp", tcp, percentiles)
	webQuantiles(m, prefix+".tls", tlsTime, percentiles)
	webQuantiles(m, prefix+".ttfb", first, percentiles)
	webQuantiles(m, prefix+".complete", complete, percentiles)
	for i, values := range bySize {
		if len(values) == 0 {
			continue
		}
		// With ten requests per size both P95 and P99 would be the maximum.
		key := prefix + "." + [...]string{"10kib", "100kib", "1mib"}[i] + ".complete."
		slices.Sort(values)
		m[key+"p50_ms"] = values[(len(values)-1)/2]
		m[key+"max_ms"] = values[len(values)-1]
	}
}

func (w webRun) report() report.Result {
	r := report.NewResult()
	r.Raw = w
	m := r.Metrics
	webStats(m, "cold", w.Cold, 50, 95)
	if w.Reuse != nil {
		m["reuse.success"] = 0
		if w.Reuse.Failure == "" {
			m["reuse.success"] = 1
			m["reuse.ttfb_ms"] = w.Reuse.TTFBMS
			m["reuse.complete_ms"] = w.Reuse.ElapsedMS
		}
	}
	webStats(m, "parallel", w.Parallel, 50, 95, 99)
	if len(w.Parallel) == ParallelRequests && m["parallel.failures"] == 0 {
		m["parallel.load_time_ms"] = w.ParallelMS
	}
	return r
}
