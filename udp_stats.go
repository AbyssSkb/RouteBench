package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"time"
)

type udpCounts struct {
	sent, received, reordered, duplicates, bursts, longest int
	txGap, rxGap                                           int64
}

func (v *udpCounts) add(x udpCounts) {
	v.sent += x.sent
	v.received += x.received
	v.reordered += x.reordered
	v.duplicates += x.duplicates
	v.bursts += x.bursts
	// Different sizes are separated by control traffic. Do not join gaps or
	// loss runs across those boundaries.
	v.longest = max(v.longest, x.longest)
	v.txGap = max(v.txGap, x.txGap)
	v.rxGap = max(v.rxGap, x.rxGap)
}

func (v udpCounts) loss() float64 { return 100 * float64(v.sent-v.received) / float64(v.sent) }

func (v udpCounts) report(m map[string]float64, prefix string) {
	m[prefix+"sent"] = float64(v.sent)
	m[prefix+"received"] = float64(v.received)
	m[prefix+"lost"] = float64(v.sent - v.received)
	m[prefix+"loss_pct"] = v.loss()
	if v.received == v.sent {
		m[prefix+"loss_iid_upper95_pct"] = -100 * math.Expm1(math.Log(.05)/float64(v.sent))
	}
	m[prefix+"reordered"] = float64(v.reordered)
	m[prefix+"duplicates"] = float64(v.duplicates)
	if v.received != 0 {
		m[prefix+"reordered_pct"] = 100 * float64(v.reordered) / float64(v.received)
		m[prefix+"duplicate_pct"] = 100 * float64(v.duplicates) / float64(v.received+v.duplicates)
	}
	m[prefix+"loss_bursts"] = float64(v.bursts)
	m[prefix+"max_consecutive_losses"] = float64(v.longest)
	if v.sent > 1 {
		m[prefix+"max_send_gap_ms"] = float64(v.txGap) / 1e6
	}
	if v.received > 1 {
		m[prefix+"max_receive_gap_ms"] = float64(v.rxGap) / 1e6
	}
}

func udpQuantiles(m map[string]float64, prefix string, ns []int64) {
	if len(ns) == 0 {
		return
	}
	slices.Sort(ns)
	for _, p := range []int{50, 95, 99} {
		m[fmt.Sprintf("%sp%d_ms", prefix, p)] = float64(ns[(p*len(ns)-1)/100]) / 1e6
	}
	m[prefix+"max_ms"] = float64(ns[len(ns)-1]) / 1e6
}

type udpStreamStats struct {
	udpCounts
	first        []int64 // indexed by send sequence; -1 indicates no delivery
	pdv, absIPDV []int64
	rxSpan       int64
}

func udpAnalyze(spec udpSpec, tx udpTx, arrivals []udpEvent) (udpStreamStats, error) {
	var x udpStreamStats
	x.sent = len(tx.SentNS)
	if x.sent == 0 || x.sent > spec.n || tx.BufferErrors < 0 || tx.BufferErrors > spec.n-x.sent || (spec.rate == 0 && x.sent != spec.n && tx.BufferErrors == 0) || tx.DurationNS <= 0 || !slices.IsSorted(tx.SentNS) || tx.SentNS[0] < 0 || tx.SentNS[x.sent-1]-tx.SentNS[0] > tx.DurationNS {
		return x, errors.New("invalid UDP sender timeline")
	}
	x.first = make([]int64, x.sent)
	for i := range x.first {
		x.first[i] = -1
	}
	high := -1
	var prev, firstRx, lastRx int64
	minTransit := int64(math.MaxInt64)
	for _, e := range arrivals {
		if e.Seq < 0 || e.Seq >= x.sent || e.SentNS != tx.SentNS[e.Seq] || e.ReceivedNS < prev {
			return x, errors.New("UDP receipt inconsistent with sender")
		}
		prev = e.ReceivedNS
		if x.first[e.Seq] >= 0 {
			x.duplicates++
			continue
		}
		x.first[e.Seq] = e.ReceivedNS
		if e.Seq < high {
			x.reordered++
		} else {
			high = e.Seq
		}
		if x.received == 0 {
			firstRx = e.ReceivedNS
		} else {
			x.rxGap = max(x.rxGap, e.ReceivedNS-lastRx)
		}
		lastRx = e.ReceivedNS
		x.received++
		minTransit = min(minTransit, e.ReceivedNS-e.SentNS)
	}
	x.rxSpan = lastRx - firstRx
	x.pdv = make([]int64, 0, x.received)
	x.absIPDV = make([]int64, 0, x.received)
	run := 0
	for i, rx := range x.first {
		if i > 0 {
			x.txGap = max(x.txGap, tx.SentNS[i]-tx.SentNS[i-1])
		}
		if rx < 0 {
			run++
			if run == 2 {
				x.bursts++
			}
			x.longest = max(x.longest, run)
			continue
		}
		run = 0
		// Clock offsets cancel. Compare only adjacent send sequences for IPDV;
		// PDV uses the minimum transit within this direction and stage.
		x.pdv = append(x.pdv, rx-tx.SentNS[i]-minTransit)
		if i > 0 && x.first[i-1] >= 0 {
			d := (rx - x.first[i-1]) - (tx.SentNS[i] - tx.SentNS[i-1])
			x.absIPDV = append(x.absIPDV, max(d, -d))
		}
	}
	return x, nil
}

func (r *result) udpStream(prefix string, spec udpSpec, tx udpTx, rx []udpEvent, drops udpDrops) (udpStreamStats, bool, error) {
	if tx.BufferErrors > 0 {
		r.Metrics[prefix+"buffer_errors"] = float64(tx.BufferErrors)
		r.Warnings = append(r.Warnings, fmt.Sprintf("%ssender buffer exhausted %d times; unsent slots excluded from loss", prefix, tx.BufferErrors))
		if len(tx.SentNS) == 0 && len(rx) == 0 {
			r.Metrics[prefix+"sent"] = 0
			r.Metrics[prefix+"unsent"] = float64(spec.n)
			return udpStreamStats{}, true, errors.New(prefix + "no UDP sends succeeded; loss unavailable")
		}
	}
	x, err := udpAnalyze(spec, tx, rx)
	if err != nil {
		return x, false, err
	}
	m := r.Metrics
	x.report(m, prefix)
	udpQuantiles(m, prefix+"abs_ipdv_", x.absIPDV)
	udpQuantiles(m, prefix+"pdv_", x.pdv)
	m[prefix+"adjacent_pairs"] = float64(len(x.absIPDV))
	m[prefix+"unsent"] = float64(spec.n - x.sent)
	bits := float64(8 * spec.size)
	sentRate := bits * float64(x.sent) * 1000 / float64(tx.DurationNS)
	// Never turn arrival compression into extra goodput. A stretched arrival
	// train, however, cannot be reported as delivered at the offered rate.
	rxWindow := max(tx.DurationNS, x.rxSpan+tx.DurationNS/int64(x.sent))
	m[prefix+"sent_mbps"] = sentRate
	m[prefix+"received_mbps"] = bits * float64(x.received) * 1000 / float64(rxWindow)
	m[prefix+"receive_window_ms"] = float64(rxWindow) / 1e6
	target := float64(spec.rate)
	if target == 0 {
		target = bits * float64(spec.n) * 1000 / float64(spec.duration)
	}
	m[prefix+"sender_shortfall_pct"] = max(0, 100*(1-sentRate/target))
	limited := sentRate < .95*target || tx.BufferErrors > 0
	if sentRate < .95*target {
		r.Warnings = append(r.Warnings, prefix+"sender below 95% of target")
	}
	if spec.rate == 0 && time.Duration(x.txGap) > 2*spec.duration/time.Duration(spec.n) {
		r.Warnings = append(r.Warnings, prefix+"sender gap exceeded two scheduled intervals")
	}
	if drops.Observed != nil {
		m[prefix+"observed_socket_drops"] = float64(*drops.Observed)
		if *drops.Observed > 0 {
			limited = true
			r.Warnings = append(r.Warnings, prefix+"receiver socket overflow; loss includes local drops")
		}
	}
	return x, limited, nil
}

func udpRTTs(sent []int64, firstUp []int64, echo []udpEvent) ([]int64, error) {
	expected := (len(sent) + udpEchoEvery - 1) / udpEchoEvery
	seen := make([]bool, expected)
	times := make([]int64, 0, expected)
	for _, e := range echo {
		if e.Seq < 0 || e.Seq >= len(sent) || e.Seq%udpEchoEvery != 0 || e.SentNS != sent[e.Seq] || firstUp[e.Seq] < 0 || e.ReceivedNS < e.SentNS {
			return nil, errors.New("UDP echo inconsistent with uplink")
		}
		i := e.Seq / udpEchoEvery
		if !seen[i] {
			seen[i] = true
			times = append(times, e.ReceivedNS-e.SentNS)
		}
	}
	return times, nil
}

func udpReportRTT(m map[string]float64, prefix string, attempts int, times []int64) {
	m[prefix+"rtt_attempts"] = float64(attempts)
	m[prefix+"rtt_samples"] = float64(len(times))
	m[prefix+"rtt_loss_pct"] = 100 * float64(attempts-len(times)) / float64(attempts)
	udpQuantiles(m, prefix+"rtt_", times)
}

func (c *client) measureUDP(ctx context.Context) (result, error) {
	r := newResult()
	addr, err := net.ResolveUDPAddr("udp4", c.addr)
	if err != nil {
		return r, err
	}
	samples := make([]udpSample, 0, udpStages)
	var upTotal, downTotal udpCounts
	var allRTT []int64
	var attempts int
	for i := 0; i < udpStages; i++ {
		spec := udpStage(c.p, i)
		label := fmt.Sprintf("UDP bidirectional · %d B", spec.size)
		if spec.rate > 0 {
			way := "upload"
			if spec.down {
				way = "download"
			}
			label = fmt.Sprintf("UDP %s %d Mbps", way, spec.rate)
		}
		c.progress.begin(fmt.Sprintf("[2/4] %s · %s sample window", label, spec.duration), 0)
		sample, err := c.udpMeasureStage(ctx, i, addr)
		if err != nil {
			return r, fmt.Errorf("UDP stage %d: %w", i, err)
		}
		samples = append(samples, sample)
		r.Raw = samples
		if spec.rate == 0 {
			prefix := fmt.Sprintf("idle.%d.", spec.size)
			up, _, err := r.udpStream(prefix+"up.", spec, sample.Up, sample.UpReceipts, sample.ServerDrops)
			if err != nil {
				return r, err
			}
			down, _, err := r.udpStream(prefix+"down.", spec, sample.Down, sample.DownReceipts, sample.ClientDrops)
			if err != nil {
				return r, err
			}
			c.progress.note("%s  upload loss %.2f%% · download loss %.2f%%", label, up.loss(), down.loss())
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
		x, limited, err := r.udpStream(fmt.Sprintf("%s%d.", prefix, spec.rate), spec, tx, rx, drops)
		if len(tx.SentNS) == 0 && tx.BufferErrors > 0 && len(rx) == 0 {
			r.Failure = fmt.Sprintf("UDP %s %d Mbps: local sender unable to send any packets", direction, spec.rate)
			c.progress.note("%s  send buffer full · loss N/A", label)
			if spec.down {
				break
			}
			i = udpFirstDown - 1
			continue
		}
		if err != nil {
			return r, err
		}
		c.progress.note("%s  received %s · loss %.2f%%", label, metric(r.Metrics, fmt.Sprintf("%s%d.received_mbps", prefix, spec.rate), " Mbps"), x.loss())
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
