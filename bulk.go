package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

type bulkTrial struct {
	Down, Up         []bulkStream `json:",omitempty"`
	Loaded, Recovery []attempt
	DrainMS          float64
	Failure          string `json:",omitempty"`
}
type bulkReport struct {
	Idle   []attempt
	Stages map[string]*bulkTrial
}

func (c *client) measureBulk(ctx context.Context) (result, error) {
	r := newResult()
	p := c.p
	if p.Warmup <= 0 || p.Window <= 0 || p.Bin <= 0 || p.Window%p.Bin != 0 {
		return r, errors.New("invalid bulk timing")
	}
	raw := &bulkReport{Stages: make(map[string]*bulkTrial)}
	r.Raw = raw
	c.progress.begin("[3/4] Throughput · idle latency baseline", 0)
	raw.Idle = c.bulkProbes(ctx, time.Now(), min(10*time.Second, p.Window))
	if err := ctx.Err(); err != nil {
		return r, err
	}
	baseline, ok := bulkLatency(&r, "idle", raw.Idle)
	names := [...]string{"Single-stream download", "Single-stream upload", "Four-stream download", "Four-stream upload", "Full duplex"}
	for i, spec := range bulkStages {
		trial := &bulkTrial{Down: make([]bulkStream, spec.down), Up: make([]bulkStream, spec.up)}
		raw.Stages[spec.name] = trial
		c.progress.begin(fmt.Sprintf("[3/4] %s · %s warm-up + %s measurement", names[i], p.Warmup, p.Window), 0)
		if err := c.runBulkStage(ctx, i, trial); err != nil {
			trial.Failure = err.Error()
			if ctx.Err() != nil || errors.Is(err, errSessionRejected) {
				return r, err
			}
			problem := fmt.Sprintf("%s: %v", spec.name, err)
			c.progress.note("%s failed: %v", names[i], err)
			if r.Failure != "" {
				r.Failure += "; "
			}
			r.Failure += problem
			if i+1 < len(bulkStages) {
				advance, stop := context.WithTimeout(ctx, bulkSetup+5*time.Second)
				var ok bool
				e := c.control(advance, fmt.Sprintf("/bulk/abandon/%d", i), &ok)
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
		if spec.up > 0 && spec.down > 0 {
			bulkRates(&r, spec.name+".down", trial.Down, p.Bin)
			bulkRates(&r, spec.name+".up", trial.Up, p.Bin)
		} else if spec.down > 0 {
			bulkRates(&r, spec.name, trial.Down, p.Bin)
		} else {
			bulkRates(&r, spec.name, trial.Up, p.Bin)
		}
		rate := metric(r.Metrics, spec.name+".mean_mbps", " Mbps")
		if spec.down > 0 && spec.up > 0 {
			rate = "↓ " + metric(r.Metrics, spec.name+".down.mean_mbps", " Mbps") + " ↑ " + metric(r.Metrics, spec.name+".up.mean_mbps", " Mbps")
		}
		c.progress.note("%s  %s · P95 latency increase %s", names[i], rate, metric(r.Metrics, spec.name+".load.delta_p95_ms", " ms"))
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
		if duplex, ok := m["duplex."+dir+".mean_mbps"]; ok {
			m["duplex."+dir+".drop_vs_single_pct"] = 100 * (1 - duplex/single)
		}
	}
	return r, nil
}

func (c *client) runBulkStage(parent context.Context, stage int, trial *bulkTrial) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	spec := bulkStages[stage]
	conns := make([]*tls.Conn, spec.down+spec.up)
	var workers sync.WaitGroup
	for i := range conns {
		workers.Go(func() {
			conn, err := c.openBulk(ctx, stage, i)
			if err != nil {
				cancel(fmt.Errorf("stream %d setup: %w", i, err))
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
	p := c.p
	epoch := time.Now()
	start := epoch.Add(p.Warmup)
	end := start.Add(p.Window)
	for i, conn := range conns {
		workers.Go(func() {
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { conn.NetConn().Close() })
			defer stop()
			var stream *bulkStream
			down := i < spec.down
			if down {
				stream = &trial.Down[i]
			} else {
				stream = &trial.Up[i-spec.down]
			}
			if err := stream.run(conn, epoch, p, down); err != nil {
				cancel(fmt.Errorf("stream %d: %w", i, err))
			}
		})
	}
	var probes sync.WaitGroup
	probes.Go(func() { trial.Loaded = c.bulkProbes(ctx, start, p.Window) })
	if c.onLoad != nil {
		c.onLoad(spec.name, start, end)
	}
	workers.Wait()
	quiet := time.Now()
	trial.DrainMS = milliseconds(quiet.Sub(end))
	if ctx.Err() == nil {
		c.progress.begin("[3/4] "+spec.name+" · measuring recovery time", 0)
		trial.Recovery = c.bulkProbes(ctx, quiet, min(5*time.Second, p.Window))
	}
	probes.Wait()
	return context.Cause(ctx)
}

// Probe launches are clocked independently: a slow handshake cannot suppress
// the next observation. Each attempt keeps its full timeout even near the end.
func (c *client) bulkProbes(ctx context.Context, start time.Time, span time.Duration) []attempt {
	interval := max(time.Nanosecond, min(500*time.Millisecond, span/10))
	count := int(span / interval)
	a := make([]attempt, count)
	var group sync.WaitGroup
	defer group.Wait()
	d := c.dialer
	for i := range a {
		select {
		case <-ctx.Done():
			return a[:i]
		case <-time.After(time.Until(start.Add(time.Duration(i) * interval))):
		}
		group.Go(func() {
			begin := time.Now()
			v := attempt{OffsetMS: milliseconds(begin.Sub(start))}
			if begin.Sub(start) >= span {
				v.Failure = "probe missed measurement window"
			} else {
				conn, err := d.DialContext(ctx, "tcp4", c.addr)
				v.ElapsedMS = milliseconds(time.Since(begin))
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

func bulkLatency(r *result, name string, a []attempt) (float64, bool) {
	stats := handshakeStats(a).Metrics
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
func bulkRecovery(a []attempt, baseline float64) (float64, bool) {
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

func bulkRates(r *result, name string, streams []bulkStream, bin time.Duration) {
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
