package udp

import (
	"context"
	"fmt"
	"net"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/progress"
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
		label := fmt.Sprintf("UDP bidirectional · %d B", spec.size)
		if spec.rate > 0 {
			way := "upload"
			if spec.down {
				way = "download"
			}
			label = fmt.Sprintf("UDP %s %d Mbps", way, spec.rate)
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
			prefix := fmt.Sprintf("idle.%d.", spec.size)
			up, _, err := recordStream(&r, prefix+"up.", spec, sample.Up, sample.UpReceipts, sample.ServerDrops)
			if err != nil {
				return r, err
			}
			down, _, err := recordStream(&r, prefix+"down.", spec, sample.Down, sample.DownReceipts, sample.ClientDrops)
			if err != nil {
				return r, err
			}
			c.Progress.Note("%s  upload loss %.2f%% · download loss %.2f%%", label, up.loss(), down.loss())
			upTotal.add(up.udpCounts)
			downTotal.add(down.udpCounts)
			times, err := udpRTTs(sample.Up.SentNS, up.first, sample.EchoReceipts)
			if err != nil {
				return r, err
			}
			echoes := (len(sample.Up.SentNS) + udpEchoEvery - 1) / udpEchoEvery
			udpReportRTT(r.Metrics, prefix, echoes, times)
			allRTT = append(allRTT, times...)
			attempts += echoes
			if i == udpFirstUp-1 {
				upTotal.report(r.Metrics, "idle.up.")
				downTotal.report(r.Metrics, "idle.down.")
				udpReportRTT(r.Metrics, "idle.", attempts, allRTT)
			}
			continue
		}
		direction := "up"
		tx, rx, drops := sample.Up, sample.UpReceipts, sample.ServerDrops
		if spec.down {
			direction = "down"
			tx, rx, drops = sample.Down, sample.DownReceipts, sample.ClientDrops
		}
		prefix := "steps." + direction + "."
		x, limited, err := recordStream(&r, fmt.Sprintf("%s%d.", prefix, spec.rate), spec, tx, rx, drops)
		if len(tx.SentNS) == 0 && tx.BufferErrors > 0 && len(rx) == 0 {
			r.Failure = fmt.Sprintf("UDP %s %d Mbps: local sender unable to send any packets", direction, spec.rate)
			c.Progress.Note("%s  send buffer full · loss N/A", label)
			if spec.down {
				break
			}
			i = udpFirstDown - 1
			continue
		}
		if err != nil {
			return r, err
		}
		c.Progress.Note("%s  received %s · loss %.2f%%", label, progress.Metric(r.Metrics, fmt.Sprintf("%s%d.received_mbps", prefix, spec.rate), " Mbps"), x.loss())
		if !limited && x.loss() <= 5 {
			r.Metrics[prefix+"max_5pct_mbps"] = float64(spec.rate)
			if x.loss() <= 1 {
				r.Metrics[prefix+"max_1pct_mbps"] = float64(spec.rate)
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
