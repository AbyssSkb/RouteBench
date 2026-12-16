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
	"sync"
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
	p.Note("Target: %s", c.Addr)
	p.Begin("Starting TLS session", 0)
	var env protocol.Envelope
	if err = c.Control(ctx, "/start", &env); err != nil {
		return
	}
	if _, e := hex.DecodeString(env.Token); e != nil || len(env.Token) != 32 {
		return r, errors.New("invalid session token")
	}
	c.Token = env.Token
	c.UDPStages = nil
	r.ServerVersion = env.Version
	r.LimitBytes = env.Limit
	r.Server = env.Environment
	r.SourceID = fmt.Sprintf("%x", sha256.Sum256([]byte(env.Peer)))[:16]
	peer, _, _ := net.SplitHostPort(c.Addr)
	m := platform.Observe(ctx, peer, c.Dialer, cancel)
	partial, warned := false, false
	defer func() {
		p.Begin("Closing session", 0)
		r.UDPStages = c.UDPStages
		end, cancelEnd := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelEnd()
		var final protocol.FinalState
		if e := c.Control(end, "/end", &final); e != nil {
			err = errors.Join(err, e)
		} else {
			r.PayloadBytes = final.Used
			for _, stage := range r.UDPStages {
				if trace, ok := final.UDP[stage.Index]; ok {
					stage.Server = &trace
				}
			}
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
			if warned || len(r.Server.Flags)+len(r.Client.Flags) > 0 {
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
	p.Note("Payload limit: %.4g GiB", float64(env.Limit)/(1<<30))
	p.Begin("Checking background traffic", 0)
	// Give both hosts one quiet interval for background traffic counters.
	select {
	case <-ctx.Done():
		return r, ctx.Err()
	case <-time.After(1200 * time.Millisecond):
	}
	usable := false
	record := func(name string, sample report.Result, e error) error {
		if e == nil && len(sample.Metrics) == 0 {
			e = errors.New("no metrics")
		}
		if e != nil {
			sample.Failure = e.Error()
		}
		r.Phases[name] = sample
		warned = warned || len(sample.Warnings) > 0
		partial = partial || sample.Failure != ""
		usable = usable || len(sample.Metrics) > 0
		if ctx.Err() != nil || errors.Is(e, protocol.ErrSessionRejected) {
			return errors.Join(context.Cause(ctx), e)
		}
		if e != nil && !errors.Is(e, context.Canceled) && name != report.UDPThroughput {
			// Never continue through an expired session just because the
			// failed data socket could not convey an HTTP status.
			check, stop := context.WithTimeout(ctx, 5*time.Second)
			var active bool
			health := c.Control(check, "/status", &active)
			stop()
			if errors.Is(health, protocol.ErrSessionRejected) {
				return errors.Join(e, health)
			}
		}
		return nil
	}

	// Only UDP uses the control channel. Join both probes before recording
	// results or starting any request that could load the measured path.
	p.Begin("[1-2/5] TCP handshakes", c.Plan.Handshakes)
	probeCtx, stopProbes := context.WithCancel(ctx)
	var group sync.WaitGroup
	var tcpResult report.Result
	var tcpErr error
	group.Go(func() { tcpResult, tcpErr = tcp.Measure(probeCtx, c) })
	udpResult, udpErr := udp.MeasureLatency(probeCtx, c)
	if errors.Is(udpErr, protocol.ErrSessionRejected) {
		stopProbes()
	}
	group.Wait()
	stopProbes()
	udpErr = record(report.UDPLatency, udpResult, udpErr)
	tcpErr = record(report.TCPLatency, tcpResult, tcpErr)
	if err := errors.Join(udpErr, tcpErr); err != nil {
		return r, err
	}

	for _, phase := range []struct {
		name    string
		measure func(context.Context, *benchmark.Client) (report.Result, error)
	}{
		{report.HTTPS, https.Measure},
		{report.TCPThroughput, throughput.Measure},
		{report.UDPThroughput, udp.MeasureThroughput},
	} {
		if ctx.Err() != nil {
			return r, ctx.Err()
		}
		sample, e := phase.measure(ctx, c)
		if err := record(phase.name, sample, e); err != nil {
			return r, err
		}
	}
	if !usable {
		return r, errors.New("all measurements failed")
	}
	return r, nil
}
