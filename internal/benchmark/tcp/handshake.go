package tcp

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type Attempt struct {
	OffsetMS  float64 `json:"offset_ms"`
	ElapsedMS float64 `json:"elapsed_ms"`
	Failure   string  `json:"failure,omitempty"`
}

func Stats(a []Attempt) report.Result {
	r := report.NewResult()
	r.Raw = a
	if len(a) == 0 {
		return r
	}
	m := r.Metrics
	m["attempts"] = float64(len(a))
	values := make([]float64, 0, len(a))
	var sum, squares, diffs, prior float64
	var failed, run, longest, pairs int
	for _, v := range a {
		if v.Failure != "" {
			failed++
			run++
			longest = max(longest, run)
			continue
		}
		t := v.ElapsedMS
		if run == 0 && len(values) > 0 {
			pairs++
			diffs += math.Abs(t - prior)
		}
		prior = t
		run = 0
		sum += t
		squares += t * t
		values = append(values, t)
	}
	m["successes"] = float64(len(values))
	m["failure_pct"] = 100 * float64(failed) / float64(len(a))
	m["max_consecutive_failures"] = float64(longest)
	if failed == 0 {
		m["failure_iid_upper_95_pct"] = 100 * (-math.Expm1(math.Log(.05) / float64(len(a))))
	}
	if len(values) == 0 {
		return r
	}
	slices.Sort(values)
	n := float64(len(values))
	mean := sum / n
	m["min_ms"] = values[0]
	m["mean_ms"] = mean
	m["max_ms"] = values[len(values)-1]
	m["stddev_ms"] = math.Sqrt(max(0, squares/n-mean*mean))
	if pairs > 0 {
		m["mean_absolute_delta_ms"] = diffs / float64(pairs)
	}
	for _, p := range []int{50, 90, 95, 99} {
		m[fmt.Sprintf("p%d_ms", p)] = values[(len(values)*p-1)/100]
	}
	for _, threshold := range []int{250, 500, 1000} {
		slow := 0
		for _, t := range values {
			if t > float64(threshold) {
				slow++
			}
		}
		m[fmt.Sprintf("successful_over_%dms_pct", threshold)] = 100 * float64(slow) / n
	}
	return r
}

func Measure(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	c.Progress.Begin("[1/5] TCP latency · handshakes", c.Plan.Handshakes)
	a := make([]Attempt, c.Plan.Handshakes)
	var group sync.WaitGroup
	start := time.Now()
	d := c.Dialer
	for i := range a {
		select {
		case <-ctx.Done():
			group.Wait()
			return Stats(a[:i]), ctx.Err()
		case <-time.After(time.Until(start.Add(time.Duration(i) * c.Plan.Interval))):
		}
		group.Go(func() {
			begin := time.Now()
			conn, err := d.DialContext(ctx, "tcp4", c.Addr)
			v := Attempt{OffsetMS: report.Milliseconds(begin.Sub(start)), ElapsedMS: report.Milliseconds(time.Since(begin))}
			if err != nil {
				v.Failure = err.Error()
			} else {
				conn.Close()
			}
			a[i] = v
			c.Progress.Completed(err != nil)
		})
	}
	group.Wait()
	r := Stats(a)
	for i, v := range a {
		if v.OffsetMS-float64(i)*report.Milliseconds(c.Plan.Interval) > report.Milliseconds(c.Plan.Interval) {
			r.Warnings = append(r.Warnings, "TCP scheduler slipped by more than one interval")
			break
		}
	}
	if r.Metrics["failure_pct"] == 100 {
		return r, fmt.Errorf("no successful TCP handshakes")
	}
	return r, ctx.Err()
}
