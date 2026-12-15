package udp

import (
	"context"
	"fmt"
	"net"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func Measure(ctx context.Context, c *benchmark.Client) (report.Result, error) {
	r := report.NewResult()
	addr, err := net.ResolveUDPAddr("udp4", c.Addr)
	if err != nil {
		return r, err
	}
	samples := make([]udpSample, 0, udpStages)
	var upTotal, downTotal udpCounts
	var allRTT []int64
	var attempts int
	for i := 0; i < udpStages; i++ {
		spec := udpStage(c.Plan, i)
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
		c.Progress.Begin(fmt.Sprintf("[2/4] %s · %s sample window", label, spec.duration), 0)
		sample, err := measureStage(ctx, c, i, addr)
		sample.ClientBuffers.report(&r, "client")
		sample.ServerBuffers.report(&r, "server")
		if err != nil {
			// Retain socket diagnostics, not unverified observations.
			sample.Failure = err.Error()
			sample.udpObservations = nil
		}
		samples = append(samples, sample)
		r.Raw = samples
		if err != nil {
			return r, fmt.Errorf("UDP stage %d: %w", i, err)
		}
		if spec.rate == 0 {
			prefix := fmt.Sprintf("baseline.%d.", spec.size)
			up, _, err := recordStream(&r, prefix+"upload.", fmt.Sprintf("UDP upload %d B", spec.size), spec, sample.Upload, sample.UploadReceipts, sample.ServerDrops)
			if err != nil {
				return r, err
			}
			down, _, err := recordStream(&r, prefix+"download.", fmt.Sprintf("UDP download %d B", spec.size), spec, sample.Download, sample.DownloadReceipts, sample.ClientDrops)
			if err != nil {
				return r, err
			}
			upTotal.add(up.udpCounts)
			downTotal.add(down.udpCounts)
			times, err := udpRTTs(sample.Upload.SentNS, up.first, sample.EchoReceipts)
			if err != nil {
				return r, err
			}
			echoes := (len(sample.Upload.SentNS) + udpEchoEvery - 1) / udpEchoEvery
			udpReportRTT(r.Metrics, prefix, echoes, times)
			allRTT = append(allRTT, times...)
			attempts += echoes
			if i == udpFirstUp-1 {
				upTotal.report(r.Metrics, "baseline.upload.")
				downTotal.report(r.Metrics, "baseline.download.")
				udpReportRTT(r.Metrics, "baseline.", attempts, allRTT)
			}
			continue
		}
		tx, rx, drops := sample.Upload, sample.UploadReceipts, sample.ServerDrops
		if spec.down {
			tx, rx, drops = sample.Download, sample.DownloadReceipts, sample.ClientDrops
		}
		prefix := "steps." + direction + "."
		step := fmt.Sprintf("%s%d.", prefix, spec.rate)
		x, limited, err := recordStream(&r, step, label, spec, tx, rx, drops)
		if len(tx.SentNS) == 0 && tx.BufferErrors > 0 && len(rx) == 0 {
			r.Failure = label + ": local sender unable to send any packets"
			if spec.down {
				break
			}
			i = udpFirstDown - 1
			continue
		}
		if err != nil {
			return r, err
		}
		if !limited && x.loss() <= 5 {
			r.Metrics[prefix+"highest_tested_rate_at_5pct_loss_mbps"] = float64(spec.rate)
			if x.loss() <= 1 {
				r.Metrics[prefix+"highest_tested_rate_at_1pct_loss_mbps"] = float64(spec.rate)
			}
			continue
		}
		if x.loss() > 5 {
			r.Warnings = append(r.Warnings, fmt.Sprintf("UDP %s: loss exceeded 5%% at %d Mbps; stopped escalation", direction, spec.rate))
		}
		if spec.down {
			break
		}
		i = udpFirstDown - 1
	}
	return r, ctx.Err()
}
