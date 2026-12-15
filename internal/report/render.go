package report

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"unicode"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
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
	if r.Status == "partial" || r.Status == "incomplete" {
		fmt.Fprintf(t, "Status: %s\n", r.Status)
	}
	if m := readings(r.Phases["tcp"].Metrics); len(m) > 0 {
		fmt.Fprintln(t, "\nTCP Handshake")
		fmt.Fprintf(t, "  Median\t%s\n  P95\t%s\n  Mean absolute variation\t%s\n  Failure rate\t%s\n",
			m.ms("p50"), m.ms("p95"), m.ms("mean_absolute_delta"), m.pct("failure"))
	}
	if m := r.Phases["udp"].Metrics; len(m) > 0 {
		fmt.Fprintln(t, "\nUDP")
		renderUDP(t, m)
	}
	if m := r.Phases["throughput"].Metrics; len(m) > 0 {
		fmt.Fprintln(t, "\nThroughput")
		renderRates(t, m)
		renderLoad(t, m)
	}
	if m := readings(r.Phases["https"].Metrics); len(m) > 0 {
		fmt.Fprintln(t, "\nHTTPS")
		fmt.Fprintf(t, "  Median cold TTFB\t%s\n  P95 cold TTFB\t%s\n  Cold failure rate\t%s\n",
			m.ms("cold.ttfb.p50"), m.ms("cold.ttfb.p95"), m.pct("cold.failure"))
		fmt.Fprintf(t, "  Parallel load time\t%s\n", m.ms("parallel.load_time"))
		if m["parallel.failure_pct"] > 0 {
			fmt.Fprintf(t, "  Parallel failure rate\t%s\n", m.pct("parallel.failure"))
		}
	}
	t.Flush()
	renderDiagnostics(w, r)
}

func renderUDP(w io.Writer, m readings) {
	fmt.Fprintln(w, "  Payload\tDownload loss\tUpload loss\tMedian RTT\tP95 RTT")
	for _, size := range []string{"64", "512", "1200"} {
		prefix := "baseline." + size + "."
		fmt.Fprintf(w, "  %s B\t%s\t%s\t%s\t%s\n", size, m.pct(prefix+"download.loss"), m.pct(prefix+"upload.loss"),
			m.ms(prefix+"rtt_p50"), m.ms(prefix+"rtt_p95"))
	}
	header := false
	for _, rate := range protocol.UDPStepMbps {
		down := fmt.Sprintf("steps.download.%d.", rate)
		up := fmt.Sprintf("steps.upload.%d.", rate)
		_, download := m[down+"sent"]
		_, upload := m[up+"sent"]
		if !download && !upload {
			continue
		}
		if !header {
			fmt.Fprintln(w, "\nUDP Throughput\n  Target\tDownload\tLoss\tUpload\tLoss")
			header = true
		}
		fmt.Fprintf(w, "  %d Mbps\t%s\t%s\t%s\t%s\n", rate,
			m.mbps(down+"received"), m.pct(down+"loss"), m.mbps(up+"received"), m.pct(up+"loss"))
	}
}

func renderRates(w io.Writer, m readings) {
	fmt.Fprintln(w, "  Mode\tDownload\tUpload")
	fmt.Fprintf(w, "  Single stream\t%s\t%s\n", m.mbps("download.single.mean"), m.mbps("upload.single.mean"))
	fmt.Fprintf(w, "  4 streams\t%s\t%s\n", m.mbps("download.parallel.mean"), m.mbps("upload.parallel.mean"))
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
			fmt.Fprintf(w, "  4-stream %s: %d/4 streams verified (%s)\n", direction, len(verified), strings.Join(verified, ", "))
		}
	}
}

func renderLoad(w io.Writer, m readings) {
	header := false
	row := func(label, stage string) {
		echo := stage + ".loaded_udp."
		_, udp := m[echo+"timeout_pct"]
		v, measured := m[stage+".loaded_tcp.p95_delta_ms"]
		if !udp && !measured {
			return
		}
		if !header {
			fmt.Fprintf(w, "\nUnder Load\n  Mode\tTCP P95 change\tUDP RTT P95\tUDP timeout (%s)\n", protocol.UDPEchoTimeout)
			header = true
		}
		delta := "N/A"
		if measured {
			delta = fmt.Sprintf("%+.2f ms", v)
		}
		fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", label, delta, m.ms(echo+"rtt_p95"), m.pct(echo+"timeout"))
	}
	for _, stage := range []struct{ label, key string }{
		{"Single-stream download", "download.single"}, {"Single-stream upload", "upload.single"},
		{"4-stream download", "download.parallel"}, {"4-stream upload", "upload.parallel"},
	} {
		row(stage.label, stage.key)
	}
	row("Full duplex", "full_duplex")
}

func renderDiagnostics(w io.Writer, r Report) {
	const limit = 5
	seen := make(map[string]bool)
	show := func(label, message string) {
		if label == "UDP: " {
			message = strings.TrimPrefix(message, "UDP ")
		}
		if r.Target != "" {
			message = strings.ReplaceAll(message, r.Target+"/", "/")
		}
		if r.Endpoint != "" {
			message = strings.ReplaceAll(message, "dial tcp4 "+r.Endpoint+": ", "")
		}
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
		for line := range strings.SplitSeq(r.Phases[phase.key].Failure, "\n") {
			show(phase.label, line)
		}
	}
	for _, problem := range r.Problems {
		for line := range strings.SplitSeq(problem, "\n") {
			show("", line)
		}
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
