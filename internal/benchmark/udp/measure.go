package udp

import (
	"context"
	"fmt"
	"net"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func Measure(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	r := report.NewResult()
	addr, err := net.ResolveUDPAddr("udp4", c.Addr)
	if err != nil {
		return r, err
	}
	samples := make([]sample, 0, stageCount)
	var upTotal, downTotal counts
	var allRTT []int64
	var attempts int
	for i := 0; i < stageCount; i++ {
		spec := stageAt(c.Plan, i)
		var label, direction string
		if spec.rate == 0 {
			label = fmt.Sprintf("UDP bidirectional · %d B", spec.size)
		} else {
			direction = "upload"
			if spec.down {
				direction = "download"
			}
			label = fmt.Sprintf("UDP %s %d Mbps", direction, spec.rate)
		}
		c.Progress.Begin("[2/4] "+label, 0)
		result, err := measureStage(ctx, c, i, addr)
		result.ClientBuffers.report(&r, "client")
		result.ServerBuffers.report(&r, "server")
		if err != nil {
			// Retain socket diagnostics, not unverified observations.
			result.Failure = err.Error()
			result.observations = nil
		}
		samples = append(samples, result)
		r.Raw = samples
		if err != nil {
			return r, fmt.Errorf("UDP stage %d: %w", i, err)
		}
		if spec.rate == 0 {
			prefix := fmt.Sprintf("baseline.%d.", spec.size)
			up, _, err := recordStream(&r, prefix+"upload.", fmt.Sprintf("UDP upload %d B", spec.size), spec, result.Upload, result.UploadReceipts, result.ServerDrops)
			if err != nil {
				return r, err
			}
			down, _, err := recordStream(&r, prefix+"download.", fmt.Sprintf("UDP download %d B", spec.size), spec, result.Download, result.DownloadReceipts, result.ClientDrops)
			if err != nil {
				return r, err
			}
			upTotal.add(up.counts)
			downTotal.add(down.counts)
			times, err := roundTripTimes(result.Upload.SentNS, up.first, result.EchoReceipts)
			if err != nil {
				return r, err
			}
			echoes := (len(result.Upload.SentNS) + echoEvery - 1) / echoEvery
			reportRTT(r.Metrics, prefix, echoes, times)
			allRTT = append(allRTT, times...)
			attempts += echoes
			if i == firstUpload-1 {
				upTotal.report(r.Metrics, "baseline.upload.")
				downTotal.report(r.Metrics, "baseline.download.")
				reportRTT(r.Metrics, "baseline.", attempts, allRTT)
			}
			continue
		}
		stop, err := recordStep(&r, spec, result, direction, label)
		if err != nil {
			return r, err
		}
		if stop {
			if spec.down {
				break
			}
			i = firstDownload - 1
		}
	}
	return r, ctx.Err()
}

// A constrained step ends only its own direction. Keep its measured values.
func recordStep(r *report.Result, spec stageSpec, result sample, direction, label string) (bool, error) {
	tx, rx, drops := result.Upload, result.UploadReceipts, result.ServerDrops
	if spec.down {
		tx, rx, drops = result.Download, result.DownloadReceipts, result.ClientDrops
	}
	step := fmt.Sprintf("steps.%s.%d.", direction, spec.rate)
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
