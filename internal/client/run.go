package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/https"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/tcp"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/throughput"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/progress"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func Run(parent context.Context, c *benchmark.Client, log io.Writer) (r report.Report, err error) {
	ctx, stop := context.WithTimeout(parent, protocol.SessionTTL)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer c.HTTP.CloseIdleConnections()
	r = report.Report{Protocol: protocol.Name, ClientVersion: protocol.Version, Target: c.Base, Endpoint: c.Addr, Started: time.Now().UTC(), Status: "incomplete", Plan: c.Plan, Phases: make(map[string]report.Result)}
	defer func() {
		r.Finished = time.Now().UTC()
		if err != nil {
			r.Problems = append(r.Problems, err.Error())
		}
	}()
	p := progress.Start(log)
	c.Progress = p
	defer func() { p.Close(); c.Progress = nil }()
	p.Begin("Starting TLS session with "+c.Addr, 0)
	var env protocol.Envelope
	if err = c.Control(ctx, "/start", &env); err != nil {
		return
	}
	if _, e := hex.DecodeString(env.Token); e != nil || len(env.Token) != 32 {
		return r, errors.New("invalid session token")
	}
	c.Token = env.Token
	r.ServerVersion = env.Version
	r.LimitBytes = env.Limit
	r.Server = env.Environment
	r.SourceID = fmt.Sprintf("%x", sha256.Sum256([]byte(env.Peer)))[:16]
	peer, _, _ := net.SplitHostPort(c.Addr)
	m := platform.Observe(ctx, peer, c.Dialer, cancel)
	partial := false
	defer func() {
		p.Begin("Closing session · checking payload usage", 0)
		end, cancelEnd := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelEnd()
		var final protocol.FinalState
		if e := c.Control(end, "/end", &final); e != nil {
			err = errors.Join(err, e)
		} else {
			r.PayloadBytes = final.Used
			r.Server = final.Environment
			if final.Limited || final.Used > r.LimitBytes {
				err = errors.Join(err, errors.New("payload budget exhausted"))
			}
		}
		r.Client = m.Snapshot()
		if cause := context.Cause(ctx); cause != nil {
			err = errors.Join(err, cause)
		}
		for _, e := range []platform.Environment{r.Client, r.Server} {
			if slices.Contains(e.Flags, "route changed or clock/scheduler discontinuity") {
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
	if env.Protocol != protocol.Name {
		return r, fmt.Errorf("incompatible server protocol: got %q, expected %q", env.Protocol, protocol.Name)
	}
	if env.Plan != c.Plan {
		return r, errors.New("incompatible test plan")
	}
	p.Note("%s → %s  %s  payload limit: %.2f GiB", c.Base, c.Addr, protocol.Name, float64(env.Limit)/(1<<30))
	p.Begin("Checking background traffic", 0)
	// Give both hosts one quiet interval for background traffic counters.
	select {
	case <-ctx.Done():
		return r, ctx.Err()
	case <-time.After(1200 * time.Millisecond):
	}
	phases := []struct {
		name    string
		measure func(context.Context, *benchmark.Client) (report.Result, error)
	}{{"tcp", tcp.Measure}, {"udp", udp.Measure}, {"bulk", throughput.Measure}, {"https", https.Measure}}
	usable := false
	for _, phase := range phases {
		if ctx.Err() != nil {
			return r, ctx.Err()
		}
		sample, e := phase.measure(ctx, c)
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
		if ctx.Err() != nil || errors.Is(e, protocol.ErrSessionRejected) {
			return r, errors.Join(context.Cause(ctx), e)
		}
		usable = usable || len(sample.Metrics) > 0
		if e != nil && phase.name != "https" {
			// Never continue through an expired session just because the
			// failed data socket could not convey an HTTP status.
			check, stop := context.WithTimeout(ctx, 5*time.Second)
			var active bool
			health := c.Control(check, "/status", &active)
			stop()
			if errors.Is(health, protocol.ErrSessionRejected) {
				return r, errors.Join(e, health)
			}
		}
		if sample.Failure != "" {
			partial = true
			r.Problems = append(r.Problems, phase.name+": "+sample.Failure)
			p.Note("%s: some results unavailable: %s", phase.name, sample.Failure)
			if e != nil {
				continue
			}
		}
		m := sample.Metrics
		switch phase.name {
		case "tcp":
			p.Note("TCP  %d attempts · median %s · P95 %s · failure rate %s", c.Plan.Handshakes, progress.Metric(m, "p50_ms", " ms"), progress.Metric(m, "p95_ms", " ms"), progress.Metric(m, "failure_pct", "%"))
		case "https":
			p.Note("HTTPS  median TTFB %s · parallel load %s · cold request failure rate %s", progress.Metric(m, "cold.ttfb.p50_ms", " ms"), progress.Metric(m, "parallel.load_ms", " ms"), progress.Metric(m, "cold.failure_pct", "%"))
		}
	}
	if !usable {
		return r, errors.New("all measurements failed")
	}
	return r, nil
}
