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
	"github.com/AbyssSkb/RouteBench/internal/progress"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type bulkTrial struct {
	Down, Up         []bulkStream `json:",omitempty"`
	Loaded, Recovery []tcp.Attempt
	DrainMS          float64
	Failure          string `json:",omitempty"`
}
type bulkReport struct {
	RetransmissionWindow string
	Idle                 []tcp.Attempt
	Stages               map[string]*bulkTrial
}

func measureTransfers(ctx context.Context, c *benchmark.Client, onLoad func(string, time.Time, time.Time)) (report.Result, error) {
	r := report.NewResult()
	p := c.Plan
	if p.Warmup <= 0 || p.Window <= 0 || p.Bin <= 0 || p.Window%p.Bin != 0 {
		return r, errors.New("invalid bulk timing")
	}
	raw := &bulkReport{
		Stages:               make(map[string]*bulkTrial),
		RetransmissionWindow: "sender: first write through final payload acknowledgement, including warmup and drain",
	}
	r.Raw = raw
	c.Progress.Begin("[3/4] Throughput · idle latency baseline", 0)
	raw.Idle = probes(ctx, c, time.Now(), min(10*time.Second, p.Window))
	if err := ctx.Err(); err != nil {
		return r, err
	}
	baseline, ok := bulkLatency(&r, "idle", raw.Idle)
	names := [...]string{"Single-stream download", "Single-stream upload", "Four-stream download", "Four-stream upload", "Full duplex"}
	for i, spec := range bulkStages {
		trial := &bulkTrial{Down: make([]bulkStream, spec.down), Up: make([]bulkStream, spec.up)}
		raw.Stages[spec.name] = trial
		c.Progress.Begin(fmt.Sprintf("[3/4] %s · %s warm-up + %s measurement", names[i], p.Warmup, p.Window), 0)
		err := runStage(ctx, c, i, trial, onLoad)
		trial.recordRates(&r, spec.name, p.Bin)
		if err != nil {
			trial.Failure = err.Error()
			if ctx.Err() != nil || errors.Is(err, protocol.ErrSessionRejected) {
				return r, err
			}
			problem := fmt.Sprintf("%s: %v", spec.name, err)
			c.Progress.Note("%s failed: %v", names[i], err)
			if r.Failure != "" {
				r.Failure += "; "
			}
			r.Failure += problem
			if i+1 < len(bulkStages) {
				advance, stop := context.WithTimeout(ctx, bulkSetup+5*time.Second)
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
		loaded, available := bulkLatency(&r, spec.name+".load", trial.Loaded)
		bulkLatency(&r, spec.name+".recovery", trial.Recovery)
		if ok && available {
			r.Metrics[spec.name+".load.delta_p95_ms"] = loaded - baseline
		}
		if ok {
			if t, recovered := bulkRecovery(trial.Recovery, baseline); recovered {
				r.Metrics[spec.name+".load.recovery_ms"] = t
			} else {
				r.Warnings = append(r.Warnings, spec.name+": recovery not observed in post-load probes")
			}
		}
		rate := progress.Metric(r.Metrics, spec.name+".mean_mbps", " Mbps")
		if spec.down > 0 && spec.up > 0 {
			rate = "↓ " + progress.Metric(r.Metrics, spec.name+".down.mean_mbps", " Mbps") + " ↑ " + progress.Metric(r.Metrics, spec.name+".up.mean_mbps", " Mbps")
		}
		c.Progress.Note("%s  %s · P95 latency increase %s", names[i], rate, progress.Metric(r.Metrics, spec.name+".load.delta_p95_ms", " ms"))
	}
	for _, dir := range []string{"down", "up"} {
		m := r.Metrics
		single := m[dir+"1.mean_mbps"]
		if single <= 0 {
			continue
		}
		if four := m[dir+"4.mean_mbps"]; four > 0 {
			m[dir+".single_vs_four_pct"] = 100 * single / four
		}
		if duplex, ok := m["duplex."+dir+".mean_mbps"]; ok && raw.Stages["duplex"].Failure == "" {
			m["duplex."+dir+".drop_vs_single_pct"] = 100 * (1 - duplex/single)
		}
	}
	return r, nil
}

func (t *bulkTrial) stream(slot int) *bulkStream {
	if slot < len(t.Down) {
		return &t.Down[slot]
	}
	return &t.Up[slot-len(t.Down)]
}

// A missing stream invalidates the aggregate, not its verified siblings.
func (t *bulkTrial) recordRates(r *report.Result, name string, bin time.Duration) {
	down, up := name, name
	if len(t.Down) > 0 && len(t.Up) > 0 {
		down, up = name+".down", name+".up"
	}
	verifiedRates(r, down, t.Down, bin)
	verifiedRates(r, up, t.Up, bin)
}

func verifiedRates(r *report.Result, name string, streams []bulkStream, bin time.Duration) {
	if len(streams) == 0 {
		return
	}
	complete := true
	for i := range streams {
		complete = complete && streams[i].Verified
	}
	if complete {
		bulkRates(r, name, streams, bin)
		return
	}
	for i := range streams {
		if streams[i].Verified {
			bulkRates(r, fmt.Sprintf("%s.stream.%d", name, i), streams[i:i+1], bin)
		}
	}
}

func runStage(parent context.Context, c *benchmark.Client, stage int, trial *bulkTrial, onLoad func(string, time.Time, time.Time)) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	spec := bulkStages[stage]
	conns := make([]*tls.Conn, spec.down+spec.up)
	var workers sync.WaitGroup
	for i := range conns {
		workers.Go(func() {
			conn, err := OpenStream(ctx, c, stage, i)
			if err != nil {
				cancel(fmt.Errorf("stream %d: %w", i, trial.stream(i).fail("setup", err)))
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
			if err := trial.stream(i).run(conn, epoch, p, i < spec.down); err != nil {
				failures[i] = fmt.Errorf("stream %d: %w", i, err)
			}
		})
	}
	var probeGroup sync.WaitGroup
	probeGroup.Go(func() { trial.Loaded = probes(ctx, c, start, p.Window) })
	onLoad(spec.name, start, end)
	workers.Wait()
	quiet := time.Now()
	trial.DrainMS = max(0, report.Milliseconds(quiet.Sub(end)))
	if err := errors.Join(failures...); err != nil {
		cancel(err)
	}
	if ctx.Err() == nil {
		c.Progress.Begin("[3/4] "+spec.name+" · measuring recovery time", 0)
		trial.Recovery = probes(ctx, c, quiet, min(5*time.Second, p.Window))
	}
	probeGroup.Wait()
	return context.Cause(ctx)
}

// Probe launches are clocked independently: a slow handshake cannot suppress
// the next observation. Each attempt keeps its full timeout even near the end.
func probes(ctx context.Context, c *benchmark.Client, start time.Time, span time.Duration) []tcp.Attempt {
	interval := max(time.Nanosecond, min(500*time.Millisecond, span/10))
	count := int(span / interval)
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

func bulkLatency(r *report.Result, name string, a []tcp.Attempt) (float64, bool) {
	stats := tcp.Stats(a).Metrics
	for _, key := range []string{"attempts", "failure_pct", "p50_ms", "p95_ms"} {
		if x, ok := stats[key]; ok {
			r.Metrics[name+"."+key] = x
		}
	}
	p95, ok := stats["p95_ms"]
	if !ok {
		r.Warnings = append(r.Warnings, name+": no successful TCP probes")
	}
	return p95, ok
}

// Time from quiescence until completion of three consecutive probes no
// slower than the idle P95. Never substitute the window length for censoring.
func bulkRecovery(a []tcp.Attempt, baseline float64) (float64, bool) {
	run := 0
	var complete float64
	for _, v := range a {
		if v.Failure != "" || v.ElapsedMS > baseline {
			run = 0
			complete = 0
			continue
		}
		run++
		complete = max(complete, v.OffsetMS+v.ElapsedMS)
		if run == 3 {
			return complete, true
		}
	}
	return 0, false
}

func bulkRates(r *report.Result, name string, streams []bulkStream, bin time.Duration) {
	speeds := make([]float64, len(streams[0].Rx.Bins))
	haveBytes, haveSegments := true, true
	var sent, retrans, segments, retransSegments uint64
	for _, stream := range streams {
		for i, n := range stream.Rx.Bins {
			speeds[i] += float64(n)
		}
		tcp := stream.Tx.TCP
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
		m[prefix+"tcp_retrans_bytes_pct"] = 100 * float64(retrans) / float64(sent)
	}
	if haveSegments {
		m[prefix+"tcp_retrans_segments_pct"] = 100 * float64(retransSegments) / float64(segments)
	}
	if !haveBytes && !haveSegments {
		r.Warnings = append(r.Warnings, name+": sender TCP retransmission counters unavailable")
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
	m[prefix+"cv_pct"] = 100 * math.Sqrt(variance/float64(n)) / mean
}
