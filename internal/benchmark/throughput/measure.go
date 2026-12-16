package throughput

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/tcp"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type trial struct {
	Stage    string        `json:"stage"`
	Down     []stream      `json:"download,omitempty"`
	Up       []stream      `json:"upload,omitempty"`
	Idle     []tcp.Attempt `json:"idle_tcp"`
	Loaded   []tcp.Attempt `json:"loaded_tcp"`
	Recovery []tcp.Attempt `json:"recovery"`
	DrainMS  float64       `json:"drain_ms"`
	Failure  string        `json:"failure,omitempty"`
}
type measurement struct {
	RetransmissionWindow string  `json:"retransmission_window"`
	Stages               []trial `json:"stages"`
}

func measureTransfers(ctx context.Context, c *benchmark.Client, onLoad func(loadPeriod)) (report.Result, error) {
	r := report.NewResult()
	p := c.Plan
	if p.Warmup <= 0 || p.Window <= 0 || p.Bin <= 0 || p.Window%p.Bin != 0 {
		return r, errors.New("invalid throughput timing")
	}
	raw := &measurement{
		Stages:               make([]trial, 0, len(stages)),
		RetransmissionWindow: "sender: first write through final payload acknowledgement, including warmup and drain",
	}
	r.Raw = raw
	var duplexComplete bool
	for i, spec := range stages {
		raw.Stages = append(raw.Stages, trial{Stage: spec.name, Down: make([]stream, spec.down), Up: make([]stream, spec.up)})
		run := &raw.Stages[i]
		c.Progress.Begin("[4/5] Idle TCP latency · "+spec.label, 0)
		run.Idle = probes(ctx, c, time.Now(), min(5*time.Second, p.Window), 40)
		if err := ctx.Err(); err != nil {
			return r, err
		}
		baseline, ok := latency(&r, spec.name+".idle_tcp", run.Idle)
		if !ok {
			r.Warnings = append(r.Warnings, spec.label+": fewer than 20 successful idle probes; no P95 comparison or recovery estimate")
		}
		c.Progress.Begin("[4/5] TCP throughput · "+spec.label, 0)
		err := runStage(ctx, c, i, run, onLoad)
		run.recordRates(&r, spec.label, p.Bin)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, protocol.ErrSessionRejected) {
				err = withServerFailure(ctx, c, i, run, err)
			}
			run.Failure = err.Error()
			if ctx.Err() != nil || errors.Is(err, protocol.ErrSessionRejected) {
				return r, err
			}
			problem := fmt.Sprintf("%s: %v", spec.label, err)
			if r.Failure != "" {
				r.Failure += "; "
			}
			r.Failure += problem
			if i+1 < len(stages) {
				advance, stop := context.WithTimeout(ctx, setupTimeout+5*time.Second)
				var ok bool
				e := c.Control(advance, fmt.Sprintf("/bulk/abandon/%d", i), &ok)
				stop()
				if e != nil {
					return r, fmt.Errorf("%s; next stage unavailable: %w", r.Failure, e)
				}
				if !ok {
					return r, errors.New(r.Failure + "; server refused stage advance")
				}
			}
			continue
		}
		loadedTCP := spec.name + ".loaded_tcp"
		loaded, available := latency(&r, loadedTCP, run.Loaded)
		latency(&r, spec.name+".recovery", run.Recovery)
		if !available {
			r.Warnings = append(r.Warnings, spec.label+": fewer than 20 successful loaded probes; no P95 comparison")
		} else if ok {
			r.Metrics[loadedTCP+".p95_delta_ms"] = loaded - baseline
		}
		if ok {
			if t, recovered := recoveryTime(run.Recovery, baseline); recovered {
				r.Metrics[loadedTCP+".recovery_time_ms"] = t
			} else {
				r.Warnings = append(r.Warnings, spec.label+": recovery not observed in post-load probes")
			}
		}
		if spec.down > 0 && spec.up > 0 {
			duplexComplete = true
		}
	}
	for _, dir := range []string{"download", "upload"} {
		m := r.Metrics
		single := m[dir+".single.mean_mbps"]
		if single <= 0 {
			continue
		}
		if parallel := m[dir+".parallel.mean_mbps"]; parallel > 0 {
			m[dir+".single_to_parallel_ratio_pct"] = 100 * single / parallel
		}
		if duplex, ok := m["full_duplex."+dir+".mean_mbps"]; ok && duplexComplete {
			m["full_duplex."+dir+".reduction_vs_single_pct"] = 100 * (1 - duplex/single)
		}
	}
	return r, nil
}

func (t *trial) stream(slot int) *stream {
	if slot < len(t.Down) {
		return &t.Down[slot]
	}
	return &t.Up[slot-len(t.Down)]
}

// A missing stream invalidates the aggregate, not its verified siblings.
func (t *trial) recordRates(r *report.Result, label string, bin time.Duration) {
	switch {
	case len(t.Down) > 0 && len(t.Up) > 0:
		verifiedRates(r, t.Stage+".download", label+" download", t.Down, bin)
		verifiedRates(r, t.Stage+".upload", label+" upload", t.Up, bin)
	case len(t.Down) > 0:
		verifiedRates(r, t.Stage, label, t.Down, bin)
	case len(t.Up) > 0:
		verifiedRates(r, t.Stage, label, t.Up, bin)
	}
}

func verifiedRates(r *report.Result, name, label string, streams []stream, bin time.Duration) {
	complete := true
	for i := range streams {
		complete = complete && streams[i].Verified
	}
	if complete {
		rates(r, name, label, streams, bin)
		return
	}
	for i := range streams {
		if streams[i].Verified {
			rates(r, fmt.Sprintf("%s.streams.%d", name, i), fmt.Sprintf("%s stream %d", label, i), streams[i:i+1], bin)
		}
	}
}

func runStage(parent context.Context, c *benchmark.Client, stage int, run *trial, onLoad func(loadPeriod)) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	spec := stages[stage]
	conns := make([]*tls.Conn, spec.down+spec.up)
	var workers sync.WaitGroup
	for i := range conns {
		workers.Go(func() {
			conn, err := OpenStream(ctx, c, stage, i)
			if err != nil {
				cancel(fmt.Errorf("stream %d: %w", i, run.stream(i).fail("setup", err)))
				return
			}
			conns[i] = conn
		})
	}
	workers.Wait()
	if err := context.Cause(ctx); err != nil {
		for _, conn := range conns {
			if conn != nil {
				conn.Close()
			}
		}
		return err
	}
	p := c.Plan
	epoch := time.Now()
	start := epoch.Add(p.Warmup)
	end := start.Add(p.Window)
	// Setup needs every slot for the barrier. Once started, let each stream
	// finish independently unless the entire session is cancelled.
	failures := make([]error, len(conns))
	for i, conn := range conns {
		workers.Go(func() {
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { conn.NetConn().Close() })
			defer stop()
			if err := run.stream(i).run(conn, epoch, p, i < spec.down); err != nil {
				failures[i] = fmt.Errorf("stream %d: %w", i, err)
			}
		})
	}
	var probeGroup sync.WaitGroup
	probeGroup.Go(func() {
		run.Loaded = probes(ctx, c, start, p.Window, max(20, int(p.Window/(250*time.Millisecond))))
	})
	onLoad(loadPeriod{Stage: spec.name, Start: start, End: end, label: spec.label})
	workers.Wait()
	quiet := time.Now()
	run.DrainMS = max(0, report.Milliseconds(quiet.Sub(end)))
	if err := errors.Join(failures...); err != nil {
		cancel(err)
	}
	if ctx.Err() == nil {
		c.Progress.Begin("[4/5] TCP recovery · "+spec.label, 0)
		run.Recovery = probes(ctx, c, quiet, min(5*time.Second, p.Window), 20)
	}
	probeGroup.Wait()
	return context.Cause(ctx)
}

// Probe launches are clocked independently: a slow handshake cannot suppress
// the next observation. Each attempt keeps its full timeout even near the end.
func probes(ctx context.Context, c *benchmark.Client, start time.Time, span time.Duration, count int) []tcp.Attempt {
	interval := span / time.Duration(count)
	a := make([]tcp.Attempt, count)
	var group sync.WaitGroup
	defer group.Wait()
	d := c.Dialer
	for i := range a {
		select {
		case <-ctx.Done():
			return a[:i]
		case <-time.After(time.Until(start.Add(time.Duration(i) * interval))):
		}
		group.Go(func() {
			begin := time.Now()
			v := tcp.Attempt{OffsetMS: report.Milliseconds(begin.Sub(start))}
			if begin.Sub(start) >= span {
				v.Failure = "probe missed measurement window"
			} else {
				conn, err := d.DialContext(ctx, "tcp4", c.Addr)
				v.ElapsedMS = report.Milliseconds(time.Since(begin))
				if err != nil {
					v.Failure = err.Error()
				} else {
					conn.Close()
				}
			}
			a[i] = v
		})
	}
	return a
}

func latency(r *report.Result, name string, a []tcp.Attempt) (float64, bool) {
	stats := tcp.Stats(a).Metrics
	for _, key := range []string{"attempts", "successes", "failure_pct", "p50_ms", "p95_ms"} {
		if x, ok := stats[key]; ok {
			r.Metrics[name+"."+key] = x
		}
	}
	// With fewer than 20 successes nearest-rank P95 is just the maximum.
	// Keep descriptive statistics but don't use it as a comparison threshold.
	return stats["p95_ms"], stats["successes"] >= 20
}

// The next two successful probes confirm recovery; they do not delay its estimate.
func recoveryTime(a []tcp.Attempt, baseline float64) (float64, bool) {
	run := 0
	for i, v := range a {
		if v.Failure != "" || v.ElapsedMS > baseline {
			run = 0
			continue
		}
		run++
		if run == 3 {
			first := a[i-2]
			return first.OffsetMS + first.ElapsedMS, true
		}
	}
	return 0, false
}

func rates(r *report.Result, name, label string, streams []stream, bin time.Duration) {
	speeds := make([]float64, len(streams[0].Rx.Bins))
	haveBytes, haveSegments := true, true
	var sent, retrans, segments, retransSegments uint64
	for _, flow := range streams {
		for i, n := range flow.Rx.Bins {
			speeds[i] += float64(n)
		}
		tcp := flow.Tx.TCP
		if tcp == nil || tcp.SentBytes == 0 {
			haveBytes = false
		} else {
			sent += tcp.SentBytes
			retrans += tcp.RetransBytes
		}
		if tcp == nil || tcp.DataSegments == 0 {
			haveSegments = false
		} else {
			segments += uint64(tcp.DataSegments)
			retransSegments += uint64(tcp.RetransSegments)
		}
	}
	prefix := name + "."
	m := r.Metrics
	if haveBytes {
		m[prefix+"tcp_retransmitted_bytes_pct"] = 100 * float64(retrans) / float64(sent)
	}
	if haveSegments {
		m[prefix+"tcp_retransmitted_segments_pct"] = 100 * float64(retransSegments) / float64(segments)
	}
	if !haveBytes && !haveSegments {
		r.Warnings = append(r.Warnings, label+": sender TCP retransmission counters unavailable")
	}
	var sum float64
	factor := 8 / (bin.Seconds() * 1e6)
	for i := range speeds {
		speeds[i] *= factor
		sum += speeds[i]
	}
	n := len(speeds)
	mean := sum / float64(n)
	var variance float64
	for _, speed := range speeds {
		variance += (speed - mean) * (speed - mean)
	}
	slices.Sort(speeds)
	m[prefix+"mean_mbps"] = mean
	m[prefix+"p10_mbps"] = speeds[(10*n-1)/100]
	m[prefix+"p50_mbps"] = speeds[(50*n-1)/100]
	m[prefix+"p90_mbps"] = speeds[(90*n-1)/100]
	m[prefix+"coefficient_of_variation_pct"] = 100 * math.Sqrt(variance/float64(n)) / mean
}
