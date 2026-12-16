package udp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func newTrace(c *benchmark.Client, index int) *report.UDPStage {
	spec := stageAt(c.Plan, index)
	name := "load echo"
	switch {
	case index < loadStage:
		name = fmt.Sprintf("%d B", spec.size)
	case index >= firstUpload:
		name = fmt.Sprintf("%s %d Mbps", spec.direction(), spec.rate)
	}
	trace := &report.UDPStage{Index: index, Name: name}
	c.UDPStages = append(c.UDPStages, trace)
	return trace
}

func finishTrace(trace *report.UDPStage, err error) {
	if err != nil {
		trace.Status, trace.Detail = "failed", err.Error()
	} else {
		trace.Status, trace.FailureAt = "measured", ""
	}
}

type series struct {
	report.Result
	channel
	addr     *net.UDPAddr
	samples  []sample
	failures []error
}

func newSeries(c *benchmark.Client, capacity int) (series, error) {
	addr, err := net.ResolveUDPAddr("udp4", c.Addr)
	return series{Result: report.NewResult(), addr: addr, samples: make([]sample, 0, capacity)}, err
}

func (s *series) collect(ctx context.Context, c *benchmark.Client, trace *report.UDPStage, spec stageSpec) (*sample, error) {
	trace.FailureAt = "setup"
	result, err := s.measureStage(ctx, c, trace, spec, s.addr)
	result.ClientBuffers.report(&s.Result, "client")
	result.ServerBuffers.report(&s.Result, "server")
	s.samples = append(s.samples, result)
	s.Raw = s.samples
	return &s.samples[len(s.samples)-1], err
}

func (s *series) finish(trace *report.UDPStage, result *sample, err error) {
	finishTrace(trace, err)
	if err == nil {
		return
	}
	result.Failure = err.Error()
	result.observations = nil
	s.failures = append(s.failures, fmt.Errorf("%s: %w", trace.Name, err))
	s.close()
	s.resume = true
}

type baseline struct {
	up, down counts
	rtt      []int64
	attempts int
}

func (b *baseline) record(r *report.Result, spec stageSpec, name string, result *sample) error {
	// Commit both directions together, only after validating all echoes.
	stage := report.NewResult()
	prefix := fmt.Sprintf("%d.", spec.size)
	up, _, err := recordStream(&stage, prefix+"upload.", "UDP upload "+name, spec, result.Upload, result.UploadReceipts, result.ServerDrops)
	if err != nil {
		return err
	}
	down, _, err := recordStream(&stage, prefix+"download.", "UDP download "+name, spec, result.Download, result.DownloadReceipts, result.ClientDrops)
	if err != nil {
		return err
	}
	times, err := roundTripTimes(result.Upload.SentNS, up.first, result.EchoReceipts)
	if err != nil {
		return err
	}
	r.Warnings = append(r.Warnings, stage.Warnings...)
	maps.Copy(r.Metrics, stage.Metrics)
	b.up.add(up.counts)
	b.down.add(down.counts)
	echoes := (len(result.Upload.SentNS) + echoEvery - 1) / echoEvery
	reportRTT(r.Metrics, prefix, echoes, times)
	b.rtt = append(b.rtt, times...)
	b.attempts += echoes
	return nil
}

func MeasureLatency(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	s, err := newSeries(c, len(payloadSizes))
	if err != nil {
		return s.Result, err
	}
	defer s.close()
	var total baseline
	for i := range payloadSizes {
		spec := stageAt(c.Plan, i)
		trace := newTrace(c, i)
		c.Progress.Detail("UDP " + trace.Name)
		result, err := s.collect(ctx, c, trace, spec)
		if err == nil {
			err = total.record(&s.Result, spec, trace.Name, result)
		}
		s.finish(trace, result, err)
		if ctx.Err() != nil || errors.Is(err, protocol.ErrSessionRejected) {
			for j := i + 1; j < len(payloadSizes); j++ {
				skipStage(c, j, "session interrupted")
			}
			return s.Result, errors.Join(ctx.Err(), errors.Join(s.failures...))
		}
	}
	c.Progress.Detail("UDP finished")
	if len(s.failures) != 0 {
		return s.Result, errors.Join(s.failures...)
	}
	total.up.report(s.Metrics, "upload.")
	total.down.report(s.Metrics, "download.")
	reportRTT(s.Metrics, "", total.attempts, total.rtt)
	return s.Result, ctx.Err()
}

func skipStage(c *benchmark.Client, index int, reason string) {
	trace := newTrace(c, index)
	trace.Status, trace.Detail = "skipped", reason
}

func MeasureThroughput(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	s, err := newSeries(c, stageCount-firstUpload)
	if err != nil {
		return s.Result, err
	}
	defer s.close()
	for _, start := range []int{firstUpload, firstDownload} {
		skip := ""
		previousFailed := false
		var ladder escalation
		for i := range protocol.UDPStepMbps {
			index := start + i
			spec := stageAt(c.Plan, index)
			if skip != "" {
				skipStage(c, index, skip)
				continue
			}
			trace := newTrace(c, index)
			c.Progress.Begin("[5/5] UDP throughput · "+trace.Name, 0)
			result, err := s.collect(ctx, c, trace, spec)
			if err == nil {
				var stop bool
				stop, err = ladder.recordStep(&s.Result, spec, *result, "UDP "+trace.Name)
				if stop {
					skip = "limited at " + trace.Name
				}
			}
			s.finish(trace, result, err)
			if ctx.Err() != nil || errors.Is(err, protocol.ErrSessionRejected) {
				for j := index + 1; j < stageCount; j++ {
					skipStage(c, j, "session interrupted")
				}
				return s.Result, errors.Join(ctx.Err(), errors.Join(s.failures...))
			}
			// A missed handshake is not evidence of saturation. Never climb
			// past an unverified transfer or a second consecutive setup failure.
			if err != nil && (previousFailed || trace.FailureAt == "transfer" || trace.FailureAt == "result") {
				skip = "failed at " + trace.Name
			}
			previousFailed = err != nil
			if previousFailed {
				ladder.previousHigh = false
			}
		}
	}
	return s.Result, errors.Join(s.failures...)
}

// A missed setup breaks the streak; only adjacent measured rates count.
type escalation struct {
	previousHigh bool
}

func (e *escalation) recordStep(r *report.Result, spec stageSpec, result sample, label string) (bool, error) {
	tx, rx, drops := result.Upload, result.UploadReceipts, result.ServerDrops
	if spec.down {
		tx, rx, drops = result.Download, result.DownloadReceipts, result.ClientDrops
	}
	step := fmt.Sprintf("%s.%d.", spec.direction(), spec.rate)
	x, limited, err := recordStream(r, step, label, spec, tx, rx, drops)
	if len(tx.SentNS) == 0 && tx.BufferErrors > 0 && len(rx) == 0 {
		return true, err
	}
	if err != nil {
		return false, err
	}
	if limited || spec.rate == protocol.UDPStepMbps[len(protocol.UDPStepMbps)-1] {
		return limited, nil
	}
	loss := x.loss()
	switch {
	case loss >= 20:
		r.Warnings = append(r.Warnings, label+": loss reached 20% or more; stopped escalation")
		return true, nil
	case loss > 5 && e.previousHigh:
		r.Warnings = append(r.Warnings, label+": loss exceeded 5% at two consecutive rates; stopped escalation")
		return true, nil
	}
	e.previousHigh = loss > 5
	return false, nil
}
