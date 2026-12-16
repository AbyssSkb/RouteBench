package udp

import (
	"context"
	"fmt"
	"net"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type series struct {
	report.Result
	addr    *net.UDPAddr
	samples []sample
}

func newSeries(c *benchmark.Client, capacity int) (series, error) {
	addr, err := net.ResolveUDPAddr("udp4", c.Addr)
	return series{Result: report.NewResult(), addr: addr, samples: make([]sample, 0, capacity)}, err
}

func (s *series) collect(ctx context.Context, c *benchmark.Client, index int, spec stageSpec) (*sample, error) {
	result, err := measureStage(ctx, c, index, spec, s.addr)
	result.ClientBuffers.report(&s.Result, "client")
	result.ServerBuffers.report(&s.Result, "server")
	if err != nil {
		// Retain socket diagnostics, not unverified observations.
		result.Failure = err.Error()
		result.observations = nil
	}
	s.samples = append(s.samples, result)
	s.Raw = s.samples
	if err != nil {
		return nil, fmt.Errorf("UDP stage %d: %w", index, err)
	}
	return &s.samples[len(s.samples)-1], nil
}

func MeasureLatency(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	s, err := newSeries(c, len(payloadSizes))
	if err != nil {
		return s.Result, err
	}
	var upTotal, downTotal counts
	var allRTT []int64
	var attempts int
	for i := range payloadSizes {
		spec := stageAt(c.Plan, i)
		c.Progress.Begin(fmt.Sprintf("[2/5] UDP latency & loss · %d B", spec.size), 0)
		result, err := s.collect(ctx, c, i, spec)
		if err != nil {
			return s.Result, err
		}
		prefix := fmt.Sprintf("%d.", spec.size)
		up, _, err := recordStream(&s.Result, prefix+"upload.", fmt.Sprintf("UDP upload %d B", spec.size), spec, result.Upload, result.UploadReceipts, result.ServerDrops)
		if err != nil {
			return s.Result, err
		}
		down, _, err := recordStream(&s.Result, prefix+"download.", fmt.Sprintf("UDP download %d B", spec.size), spec, result.Download, result.DownloadReceipts, result.ClientDrops)
		if err != nil {
			return s.Result, err
		}
		upTotal.add(up.counts)
		downTotal.add(down.counts)
		times, err := roundTripTimes(result.Upload.SentNS, up.first, result.EchoReceipts)
		if err != nil {
			return s.Result, err
		}
		echoes := (len(result.Upload.SentNS) + echoEvery - 1) / echoEvery
		reportRTT(s.Metrics, prefix, echoes, times)
		allRTT = append(allRTT, times...)
		attempts += echoes
	}
	upTotal.report(s.Metrics, "upload.")
	downTotal.report(s.Metrics, "download.")
	reportRTT(s.Metrics, "", attempts, allRTT)
	return s.Result, ctx.Err()
}

func MeasureThroughput(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	s, err := newSeries(c, stageCount-firstUpload)
	if err != nil {
		return s.Result, err
	}
	for _, start := range []int{firstUpload, firstDownload} {
		for i := range protocol.UDPStepMbps {
			index := start + i
			spec := stageAt(c.Plan, index)
			direction := "upload"
			if spec.down {
				direction = "download"
			}
			label := fmt.Sprintf("%s %d Mbps", direction, spec.rate)
			c.Progress.Begin("[5/5] UDP throughput · "+label, 0)
			result, err := s.collect(ctx, c, index, spec)
			if err != nil {
				return s.Result, err
			}
			stop, err := recordStep(&s.Result, spec, *result, direction, "UDP "+label)
			if err != nil {
				return s.Result, err
			}
			if stop {
				break
			}
		}
	}
	return s.Result, ctx.Err()
}

// A constrained step ends only its own direction. Keep its measured values.
func recordStep(r *report.Result, spec stageSpec, result sample, direction, label string) (bool, error) {
	tx, rx, drops := result.Upload, result.UploadReceipts, result.ServerDrops
	if spec.down {
		tx, rx, drops = result.Download, result.DownloadReceipts, result.ClientDrops
	}
	step := fmt.Sprintf("%s.%d.", direction, spec.rate)
	x, limited, err := recordStream(r, step, label, spec, tx, rx, drops)
	if len(tx.SentNS) == 0 && tx.BufferErrors > 0 && len(rx) == 0 {
		r.Failure = label + ": sender could not send any packets"
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if x.loss() > 5 && spec.rate < protocol.UDPStepMbps[len(protocol.UDPStepMbps)-1] {
		r.Warnings = append(r.Warnings, label+": loss exceeded 5%; stopped escalation")
		return true, nil
	}
	return limited, nil
}
