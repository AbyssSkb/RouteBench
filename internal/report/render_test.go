package report_test

import (
	"strings"
	"testing"

	"github.com/AbyssSkb/RouteBench/internal/report"
)

func render(t *testing.T, r report.Report, want ...string) string {
	t.Helper()
	var b strings.Builder
	report.Render(&b, r)
	out := b.String()
	compact := strings.Join(strings.Fields(out), " ")
	for _, text := range want {
		if !strings.Contains(compact, text) {
			t.Errorf("missing %q in:\n%s", text, out)
		}
	}
	return out
}

func TestRenderMeasuredValues(t *testing.T) {
	r := report.Report{Target: "example.org", Status: "complete", Phases: map[string]report.Result{
		"tcp": {Metrics: map[string]float64{"p50_ms": 10, "p95_ms": 15, "mean_abs_delta_ms": 0.123, "failure_pct": 0}},
		"udp": {Metrics: map[string]float64{
			"baseline.download.loss_pct": 0, "baseline.upload.loss_pct": 0.4,
			"baseline.rtt_p50_ms": 12, "baseline.rtt_p95_ms": 30,
			"baseline.1200.download.abs_ipdv_p95_ms": 1.25, "baseline.1200.upload.abs_ipdv_p95_ms": 2.75,
			"steps.download.highest_tested_rate_at_1pct_loss_mbps": 50,
			"steps.upload.highest_tested_rate_at_1pct_loss_mbps":   10,
		}},
		"throughput": {Metrics: map[string]float64{
			"baseline.p50_ms": 11, "baseline.p95_ms": 20, "baseline.failure_pct": 0,
			"download.single.mean_mbps": 30, "upload.single.mean_mbps": 12,
			"download.parallel.mean_mbps": 95, "upload.parallel.mean_mbps": 40,
			"full_duplex.download.mean_mbps": 25, "full_duplex.upload.mean_mbps": 10,
			"full_duplex.loaded_tcp.p95_increase_ms": -1, "full_duplex.loaded_tcp.recovery_ms": 250,
			"full_duplex.loaded_udp.loss_pct": 0, "full_duplex.download.tcp_retransmitted_bytes_pct": 0.15,
			"full_duplex.upload.tcp_retransmitted_segments_pct": 0.25,
		}},
		"https": {Metrics: map[string]float64{
			"cold.ttfb.p50_ms": 51, "cold.ttfb.p95_ms": 79, "cold.failure_pct": 1,
			"cold.10kib.complete.p50_ms": 60, "cold.100kib.complete.p50_ms": 90, "cold.1mib.complete.p50_ms": 250,
			"parallel.load_ms": 410, "parallel.failure_pct": 0,
		}},
	}}
	out := render(t, r,
		"example.org [complete] TCP Connectivity Median 10.00 ms P95 15.00 ms Mean abs. change 0.12 ms Failed 0.00%",
		"UDP Quality", "All sizes 0.00% 0.40% 12.00 ms 30.00 ms", "1.25 ms / 2.75 ms",
		"Highest tested at <=1% loss: down 50.00 Mbps, up 10.00 Mbps",
		"Throughput Mean rate Download Upload Single stream 30.00 Mbps 12.00 Mbps Parallel (4) 95.00 Mbps 40.00 Mbps Full duplex 25.00 Mbps 10.00 Mbps",
		"Under Load TCP baseline: median 11.00 ms, P95 20.00 ms, failed 0.00%",
		"Full duplex -1.00 ms 250.00 ms 0.00% Down 0.15% Up N/A",
		"HTTPS Performance Cold TTFB Median 51.00 ms P95 79.00 ms Failed 1.00%",
		"Cold load (median) 10 KiB 60.00 ms 100 KiB 90.00 ms 1 MiB 250.00 ms",
		"Parallel HTTP/2 Load 410.00 ms Failed 0.00%")
	if strings.Contains(out, "Diagnostics") || strings.Contains(out, "0.25%") {
		t.Errorf("unexpected diagnostics or segment retransmission rate:\n%s", out)
	}
	if strings.Contains(out, "_ms") || strings.Contains(out, "_mbps") || strings.Contains(out, "_pct") {
		t.Errorf("terminal exposed metric keys:\n%s", out)
	}
}

func TestRenderPartialStreamsAndDiagnostics(t *testing.T) {
	failure := "Parallel download: stream 1: drain: " + strings.Repeat("x", 300) + " i/o timeout"
	warning := "recovery not observed"
	r := report.Report{Target: "example.org", Status: "partial", Phases: map[string]report.Result{
		"throughput": {Failure: failure, Warnings: []string{warning}, Metrics: map[string]float64{
			"download.parallel.streams.0.mean_mbps": 12, "download.parallel.streams.2.mean_mbps": 24,
			"upload.parallel.mean_mbps": 0, "full_duplex.download.mean_mbps": 75,
		}},
		"https": {Metrics: map[string]float64{"parallel.failure_pct": 20}},
	}, Problems: []string{failure}}
	r.Client.Flags = []string{"busy CPU"}
	r.Server.Flags = []string{"busy CPU"}
	out := render(t, r, "[partial]", "Parallel (4) N/A 0.00 Mbps", "Full duplex 75.00 Mbps N/A",
		"Parallel download: 2/4 streams verified (0: 12.00 Mbps, 2: 24.00 Mbps)",
		"Parallel HTTP/2 Load N/A Failed 20.00%", "Throughput: Parallel download: stream 1: drain:",
		"i/o timeout", "Client and server: busy CPU")
	for _, text := range []string{"i/o timeout", warning, "busy CPU"} {
		if strings.Count(out, text) != 1 {
			t.Errorf("expected one occurrence of %q in:\n%s", text, out)
		}
	}
	if strings.Contains(out, "36.00 Mbps") || strings.Contains(out, failure) {
		t.Errorf("invented an aggregate or dumped a full error:\n%s", out)
	}
}

func TestRenderIncomplete(t *testing.T) {
	r := report.Report{Target: "example.org", Status: "incomplete", Problems: []string{
		"session rejected\npeer message\x1b[31m", "one", "two", "three", "four", "five", "six",
	}}
	out := render(t, r, "[incomplete] TCP Connectivity N/A UDP Quality N/A Throughput N/A Under Load N/A HTTPS Performance N/A",
		"Diagnostics ! session rejected peer message", "2 more in the JSON report")
	if strings.ContainsAny(out, "\x1b%") || strings.Contains(out, "Mbps") || strings.Contains(out, "\npeer") {
		t.Errorf("missing measurements or unsafe diagnostic rendered incorrectly:\n%s", out)
	}
}
