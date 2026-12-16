package https

import "testing"

func TestColdTimingSummaries(t *testing.T) {
	var run webRun
	for i := range 30 {
		ms := float64(30 - i)
		run.Cold = append(run.Cold, webSample{ID: i, TCPMS: ms, TLSMS: ms, TTFBMS: ms, ElapsedMS: ms})
	}
	run.Cold[0].Failure = "truncated"
	run.Parallel = []webSample{{Reused: true, ElapsedMS: 99}}
	m := run.report().Metrics
	for _, timing := range []string{"tcp", "tls", "ttfb", "complete"} {
		key := "cold." + timing
		if _, ok := m[key+".p99_ms"]; ok || m[key+".p50_ms"] != 15 || m[key+".p95_ms"] != 28 {
			t.Fatalf("incorrect cold distribution for %s: %v", key, m)
		}
	}
	for size, want := range map[string][2]float64{"10kib": {15, 27}, "100kib": {14, 29}, "1mib": {13, 28}} {
		key := "cold." + size + ".complete."
		_, p95 := m[key+"p95_ms"]
		_, p99 := m[key+"p99_ms"]
		if p95 || p99 || m[key+"p50_ms"] != want[0] || m[key+"max_ms"] != want[1] {
			t.Fatalf("incorrect resource distribution for %s: %v", size, m)
		}
	}
	if m["parallel.complete.p99_ms"] != 99 || m["cold.failures"] != 1 {
		t.Fatal("lost parallel timing or request failure", m)
	}
}
