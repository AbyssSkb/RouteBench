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
		"tcp_latency": {Metrics: map[string]float64{"p50_ms": 10, "p95_ms": 15, "mean_absolute_delta_ms": 0.123, "failure_pct": 0}},
		"udp_latency": {Metrics: map[string]float64{
			"1200.download.loss_pct": 0, "1200.upload.loss_pct": 0.4,
			"1200.rtt_p50_ms": 12, "1200.rtt_p95_ms": 30,
			"1200.download.absolute_ipdv_p95_ms": 1.25, "1200.upload.absolute_ipdv_p95_ms": 2.75,
		}},
		"udp_throughput": {Metrics: map[string]float64{
			"download.10.sent": 100, "download.10.received_mbps": 9.99, "download.10.loss_pct": 0,
			"upload.10.sent": 100, "upload.10.received_mbps": 6.57, "upload.10.loss_pct": 0,
			"download.25.sent": 100, "download.25.received_mbps": 0, "download.25.loss_pct": 100,
		}},
		"tcp_throughput": {Metrics: map[string]float64{
			"download.single.tcp_retransmitted_bytes_pct":   0,
			"upload.single.tcp_retransmitted_bytes_pct":     1.23,
			"download.parallel.tcp_retransmitted_bytes_pct": 2.34,
			"download.single.mean_mbps":                     30, "upload.single.mean_mbps": 12,
			"download.parallel.mean_mbps": 95, "upload.parallel.mean_mbps": 40,
			"full_duplex.download.mean_mbps": 25, "full_duplex.upload.mean_mbps": 10,
			"full_duplex.loaded_tcp.p95_delta_ms": -1, "full_duplex.loaded_tcp.recovery_time_ms": 250,
			"upload.single.loaded_udp.timeout_pct": 100,
			"full_duplex.loaded_udp.timeout_pct":   0, "full_duplex.loaded_udp.rtt_p95_ms": 1696.07,
			"full_duplex.download.tcp_retransmitted_bytes_pct":  0.15,
			"full_duplex.upload.tcp_retransmitted_segments_pct": 0.25,
		}},
		"https": {Metrics: map[string]float64{
			"cold.ttfb.p50_ms": 51, "cold.ttfb.p95_ms": 79, "cold.failure_pct": 1,
			"cold.10kib.complete.p50_ms": 60, "cold.100kib.complete.p50_ms": 90, "cold.1mib.complete.p50_ms": 250,
			"parallel.load_time_ms": 410, "parallel.failure_pct": 0,
		}},
	}}
	out := render(t, r,
		"TCP Latency Median handshake 10.00 ms P95 handshake 15.00 ms Mean absolute variation 0.12 ms Connection failure rate 0.00%",
		"UDP Latency Payload Download loss Upload loss Median RTT P95 RTT", "1200 B 0.00% 0.40% 12.00 ms 30.00 ms HTTPS",
		"UDP Throughput Target Download Loss Upload Loss 10 Mbps 9.99 Mbps 0.00% 6.57 Mbps 0.00% 25 Mbps 0.00 Mbps 100.00% N/A N/A",
		"TCP Throughput Mode Download Retrans Upload Retrans Single stream 30.00 Mbps 0.00% 12.00 Mbps 1.23% 4 streams 95.00 Mbps 2.34% 40.00 Mbps N/A Full duplex 25.00 Mbps 0.15% 10.00 Mbps N/A",
		"Latency Under Load Mode TCP handshake P95 change UDP RTT P95 UDP timeout (2s)",
		"Single-stream upload N/A N/A 100.00%",
		"Full duplex -1.00 ms 1696.07 ms 0.00% UDP Throughput",
		"HTTPS Median cold TTFB 51.00 ms P95 cold TTFB 79.00 ms Cold failure rate 1.00% Parallel load time 410.00 ms")
	if strings.Contains(out, "Diagnostics") || strings.Contains(out, "0.25%") || strings.Contains(out, "example.org") || strings.Contains(out, "Recovery") {
		t.Errorf("unexpected summary detail:\n%s", out)
	}
	if strings.Contains(out, "_ms") || strings.Contains(out, "_mbps") || strings.Contains(out, "_pct") {
		t.Errorf("terminal exposed metric keys:\n%s", out)
	}
}

func TestRenderPartialStreamsAndDiagnostics(t *testing.T) {
	failure := "4-stream download: stream 1: drain: " + strings.Repeat("x", 300) + " i/o timeout"
	warning := "recovery not observed"
	r := report.Report{Target: "example.org", Status: "partial", Phases: map[string]report.Result{
		"tcp_throughput": {Failure: failure, Warnings: []string{warning}, Metrics: map[string]float64{
			"download.parallel.streams.0.mean_mbps": 12, "download.parallel.streams.2.mean_mbps": 24,
			"upload.parallel.mean_mbps": 0, "full_duplex.download.mean_mbps": 75,
		}},
		"https": {Metrics: map[string]float64{"parallel.failure_pct": 20}},
	}, Problems: []string{failure}}
	r.Client.Flags = []string{"busy CPU"}
	r.Server.Flags = []string{"busy CPU"}
	out := render(t, r, "Status: partial", "4 streams N/A N/A 0.00 Mbps N/A", "Full duplex 75.00 Mbps N/A N/A N/A",
		"4-stream download: 2/4 streams verified (0: 12.00 Mbps, 2: 24.00 Mbps)",
		"Parallel load time N/A Parallel failure rate 20.00%", "TCP Throughput: 4-stream download: stream 1: drain:",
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

func TestRenderUDPInterruptedSteps(t *testing.T) {
	r := report.Report{Status: "partial", Phases: map[string]report.Result{
		report.UDPLatency:    {Failure: "512 B: UDP address verification failed"},
		report.UDPThroughput: {Failure: "download 5 Mbps: verification failed"},
	}, UDPStages: []*report.UDPStage{
		{Name: "512 B", Status: "failed"},
		{Name: "download 5 Mbps", Status: "failed"},
		{Name: "upload 5 Mbps", Status: "skipped"},
	}}
	render(t, r, "512 B Failed", "5 Mbps Failed N/A Skipped N/A", "UDP Latency: 512 B: UDP address verification failed")
}

func TestRenderIncomplete(t *testing.T) {
	r := report.Report{Target: "example.org", Status: "incomplete", Problems: []string{
		"session rejected\npeer message\x1b[31m", "one", "two", "three", "four", "five", "six",
	}}
	out := render(t, r, "Status: incomplete Diagnostics ! session rejected ! peer message", "3 more in the JSON report")
	if strings.ContainsAny(out, "\x1b%") || strings.Contains(out, "N/A") || strings.Contains(out, "\npeer") {
		t.Errorf("missing measurements or unsafe diagnostic rendered incorrectly:\n%s", out)
	}
}
