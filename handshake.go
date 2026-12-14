package main

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

type attempt struct {
	OffsetMS  float64
	ElapsedMS float64
	Failure   string `json:",omitempty"`
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func handshakeStats(a []attempt) result {
	r := newResult()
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
	m["failure_pct"] = 100 * float64(failed) / float64(len(a))
	m["max_consecutive_failures"] = float64(longest)
	if failed == 0 {
		m["failure_iid_upper95_pct"] = 100 * (-math.Expm1(math.Log(.05) / float64(len(a))))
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
		m["jitter_ms"] = diffs / float64(pairs)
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

func (c *client) measureHandshake(ctx context.Context) (result, error) {
	c.progress.begin("[1/4] TCP handshakes", c.p.Handshakes)
	a := make([]attempt, c.p.Handshakes)
	var group sync.WaitGroup
	start := time.Now()
	d := c.dialer
	for i := range a {
		select {
		case <-ctx.Done():
			group.Wait()
			return handshakeStats(a[:i]), ctx.Err()
		case <-time.After(time.Until(start.Add(time.Duration(i) * c.p.Interval))):
		}
		group.Go(func() {
			begin := time.Now()
			conn, err := d.DialContext(ctx, "tcp4", c.addr)
			v := attempt{OffsetMS: milliseconds(begin.Sub(start)), ElapsedMS: milliseconds(time.Since(begin))}
			if err != nil {
				v.Failure = err.Error()
			} else {
				conn.Close()
			}
			a[i] = v
			c.progress.completed(err != nil)
		})
	}
	group.Wait()
	r := handshakeStats(a)
	for i, v := range a {
		if v.OffsetMS-float64(i)*milliseconds(c.p.Interval) > milliseconds(c.p.Interval) {
			r.Warnings = append(r.Warnings, "TCP scheduler slipped by more than one interval")
			break
		}
	}
	if r.Metrics["failure_pct"] == 100 {
		return r, fmt.Errorf("no successful TCP handshakes")
	}
	return r, ctx.Err()
}
