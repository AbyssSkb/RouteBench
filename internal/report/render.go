package report

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"unicode"
)

type readings map[string]float64

func (m readings) format(key, unit string) string {
	if x, ok := m[key]; ok {
		return fmt.Sprintf("%.2f%s", x, unit)
	}
	return "N/A"
}

func (m readings) ms(key string) string   { return m.format(key+"_ms", " ms") }
func (m readings) pct(key string) string  { return m.format(key+"_pct", "%") }
func (m readings) mbps(key string) string { return m.format(key+"_mbps", " Mbps") }

// Render shows the measured highlights. The JSON report retains the samples and full diagnostics.
func Render(w io.Writer, r Report) {
	t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(t, "%s [%s]\n", r.Target, r.Status)
	section := func(title, phase string) readings {
		fmt.Fprintln(t, "\n"+title)
		m := r.Phases[phase].Metrics
		if len(m) == 0 {
			fmt.Fprintln(t, "  N/A")
		}
		return m
	}
	if m := section("TCP Connectivity", "tcp"); len(m) > 0 {
		fmt.Fprintf(t, "  Median %s\tP95 %s\tMean abs. change %s\tFailed %s\n",
			m.ms("p50"), m.ms("p95"), m.ms("mean_abs_delta"), m.pct("failure"))
	}
	if m := section("UDP Quality", "udp"); len(m) > 0 {
		renderUDP(t, m)
	}
	if m := section("Throughput", "throughput"); len(m) > 0 {
		renderRates(t, m)
	}
	if m := section("Under Load", "throughput"); len(m) > 0 {
		renderLoad(t, m)
	}
	if m := section("HTTPS Performance", "https"); len(m) > 0 {
		fmt.Fprintf(t, "  Cold TTFB\tMedian %s\tP95 %s\tFailed %s\n",
			m.ms("cold.ttfb.p50"), m.ms("cold.ttfb.p95"), m.pct("cold.failure"))
		fmt.Fprintf(t, "  Cold load (median)\t10 KiB %s\t100 KiB %s\t1 MiB %s\n",
			m.ms("cold.10kib.complete.p50"), m.ms("cold.100kib.complete.p50"), m.ms("cold.1mib.complete.p50"))
		fmt.Fprintf(t, "  Parallel HTTP/2\tLoad %s\tFailed %s\n", m.ms("parallel.load"), m.pct("parallel.failure"))
	}
	t.Flush()
	renderDiagnostics(w, r)
}

func renderUDP(w io.Writer, m readings) {
	fmt.Fprintln(w, "  Baseline\tDown loss\tUp loss\tRTT P50\tRTT P95\tAbs IPDV P95 (down / up)")
	for _, size := range []string{"", "64", "512", "1200"} {
		prefix, label := "baseline.", "All sizes"
		if size != "" {
			prefix, label = prefix+size+".", size+" B"
		}
		fmt.Fprintf(w, "  %s\t%s\t%s\t%s\t%s", label, m.pct(prefix+"download.loss"), m.pct(prefix+"upload.loss"),
			m.ms(prefix+"rtt_p50"), m.ms(prefix+"rtt_p95"))
		if size != "" {
			fmt.Fprintf(w, "\t%s / %s", m.ms(prefix+"download.abs_ipdv_p95"), m.ms(prefix+"upload.abs_ipdv_p95"))
		}
		fmt.Fprintln(w)
	}
	for _, loss := range []string{"1", "5"} {
		key := ".highest_tested_rate_at_" + loss + "pct_loss"
		fmt.Fprintf(w, "  Highest tested at <=%s%% loss: down %s, up %s\n", loss, m.mbps("steps.download"+key), m.mbps("steps.upload"+key))
	}
}

func renderRates(w io.Writer, m readings) {
	fmt.Fprintln(w, "  Mean rate\tDownload\tUpload")
	fmt.Fprintf(w, "  Single stream\t%s\t%s\n", m.mbps("download.single.mean"), m.mbps("upload.single.mean"))
	fmt.Fprintf(w, "  Parallel (4)\t%s\t%s\n", m.mbps("download.parallel.mean"), m.mbps("upload.parallel.mean"))
	fmt.Fprintf(w, "  Full duplex\t%s\t%s\n", m.mbps("full_duplex.download.mean"), m.mbps("full_duplex.upload.mean"))

	// A partial parallel run has individual rates, never a four-stream total.
	for _, direction := range []string{"download", "upload"} {
		if _, complete := m[direction+".parallel.mean_mbps"]; complete {
			continue
		}
		var verified []string
		for i := range 4 {
			key := fmt.Sprintf("%s.parallel.streams.%d.mean", direction, i)
			if _, ok := m[key+"_mbps"]; ok {
				verified = append(verified, fmt.Sprintf("%d: %s", i, m.mbps(key)))
			}
		}
		if len(verified) > 0 {
			fmt.Fprintf(w, "  Parallel %s: %d/4 streams verified (%s)\n", direction, len(verified), strings.Join(verified, ", "))
		}
	}
}

func renderLoad(w io.Writer, m readings) {
	fmt.Fprintf(w, "  TCP baseline: median %s, P95 %s, failed %s\n",
		m.ms("baseline.p50"), m.ms("baseline.p95"), m.pct("baseline.failure"))
	fmt.Fprintln(w, "  Stage\tTCP P95 delta\tRecovery\tUDP loss\tTCP retrans. (bytes)")
	retrans := func(rate string) string { return m.pct(rate+".tcp_retransmitted_bytes") }
	row := func(label, stage, counters string) {
		fmt.Fprintf(w, "  %s\t%s\t%s\t%s\t%s\n", label, m.ms(stage+".loaded_tcp.p95_increase"),
			m.ms(stage+".loaded_tcp.recovery"), m.pct(stage+".loaded_udp.loss"), counters)
	}
	for _, stage := range []struct{ label, key string }{
		{"Single download", "download.single"}, {"Single upload", "upload.single"},
		{"Parallel download", "download.parallel"}, {"Parallel upload", "upload.parallel"},
	} {
		row(stage.label, stage.key, retrans(stage.key))
	}
	row("Full duplex", "full_duplex", "Down "+retrans("full_duplex.download")+"  Up "+retrans("full_duplex.upload"))
}

func renderDiagnostics(w io.Writer, r Report) {
	const limit = 5
	seen := make(map[string]bool)
	show := func(label, message string) {
		if message == "" || seen[message] {
			return
		}
		if len(seen) == 0 {
			fmt.Fprintln(w, "\nDiagnostics")
		}
		seen[message] = true
		if len(seen) > limit {
			return
		}
		// Joined stream errors and peer-provided text must stay on one line.
		text := strings.Map(func(c rune) rune {
			if unicode.IsControl(c) {
				return ' '
			}
			return c
		}, message)
		if len(text) > 88 {
			if chars := []rune(text); len(chars) > 88 {
				text = string(chars[:60]) + " ... " + string(chars[len(chars)-23:])
			}
		}
		fmt.Fprintf(w, "  ! %s%s\n", label, text)
	}
	phases := []struct{ key, label string }{{"tcp", "TCP: "}, {"udp", "UDP: "}, {"throughput", "Throughput: "}, {"https", "HTTPS: "}}
	for _, phase := range phases {
		show(phase.label, r.Phases[phase.key].Failure)
	}
	for _, problem := range r.Problems {
		show("", problem)
	}
	for _, phase := range phases {
		for _, warning := range r.Phases[phase.key].Warnings {
			show(phase.label, warning)
		}
	}
	for _, flag := range r.Client.Flags {
		label := "Client: "
		if slices.Contains(r.Server.Flags, flag) {
			label = "Client and server: "
		}
		show(label, flag)
	}
	for _, flag := range r.Server.Flags {
		show("Server: ", flag)
	}
	if len(seen) > limit {
		fmt.Fprintf(w, "  ... %d more in the JSON report\n", len(seen)-limit)
	}
}
