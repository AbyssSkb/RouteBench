package throughput

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

// A reply arriving after the stage belongs to the stage in which it was sent.
type echoPoint struct {
	Sent     time.Time     `json:"sent_at"`
	Duration time.Duration `json:"duration_ns"`
}
type loadPeriod struct {
	Stage string    `json:"stage"`
	Start time.Time `json:"started_at"`
	End   time.Time `json:"finished_at"`
	label string
}

func Measure(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	var windows []loadPeriod
	var points []echoPoint
	var mu sync.Mutex
	onLoad := func(period loadPeriod) {
		mu.Lock()
		defer mu.Unlock()
		windows = append(windows, period)
	}

	probes, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- udp.LoadEcho(probes, c, func(t time.Time, d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			points = append(points, echoPoint{t, d})
		})
	}()
	r, err := measureTransfers(ctx, c, onLoad)
	stop()
	probeErr := <-done
	if probeErr != nil && probeErr != context.Canceled {
		if errors.Is(probeErr, protocol.ErrSessionRejected) {
			return r, probeErr
		}
		message := fmt.Sprintf("UDP load probe: %v", probeErr)
		if r.Failure == "" {
			r.Failure = message
		} else {
			r.Warnings = append(r.Warnings, message)
		}
	}
	if r.Metrics == nil {
		r.Metrics = map[string]float64{}
	}
	for _, w := range windows {
		if _, valid := r.Metrics[w.Stage+".loaded_tcp.attempts"]; !valid {
			continue
		}
		w.recordEchoes(&r, points)
	}
	r.Raw = struct {
		Transfer any          `json:"transfer"`
		Periods  []loadPeriod `json:"periods"`
		Echo     []echoPoint  `json:"echo"`
	}{r.Raw, windows, points}
	return r, err
}

// A zero duration means no valid echo by the deadline, not a zero RTT.
func (w loadPeriod) recordEchoes(r *report.Result, points []echoPoint) {
	var latency []float64
	var sent int
	for _, pt := range points {
		if pt.Sent.Before(w.Start) || !pt.Sent.Before(w.End) {
			continue
		}
		sent++
		if pt.Duration > 0 {
			latency = append(latency, report.Milliseconds(pt.Duration))
		}
	}
	if sent == 0 {
		r.Warnings = append(r.Warnings, w.label+": no UDP load samples")
		return
	}
	base := w.Stage + ".loaded_udp."
	r.Metrics[base+"sent"] = float64(sent)
	r.Metrics[base+"timeout_ms"] = report.Milliseconds(protocol.UDPEchoTimeout)
	r.Metrics[base+"timeout_pct"] = float64(sent-len(latency)) * 100 / float64(sent)
	if len(latency) > 0 {
		slices.Sort(latency)
		r.Metrics[base+"rtt_p95_ms"] = latency[(len(latency)*95-1)/100]
	}
}
