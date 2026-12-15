package tcp

import (
	"math"
	"testing"
)

func TestFailedHandshakeNotFastSample(t *testing.T) {
	m := Stats([]Attempt{{ElapsedMS: 250}, {Failure: "reset"}, {Failure: "timeout", ElapsedMS: 5000}, {ElapsedMS: 501}, {ElapsedMS: 501}}).Metrics
	if delta, ok := m["mean_absolute_delta_ms"]; !ok || m["failure_pct"] != 40 || m["p95_ms"] != 501 || m["max_consecutive_failures"] != 2 || delta != 0 || math.Abs(m["successful_over_250ms_pct"]-200./3) > 1e-9 {
		t.Fatal(m)
	}
	all := Stats([]Attempt{{Failure: "reset"}}).Metrics
	if _, ok := all["mean_ms"]; ok {
		t.Fatal("false latency for failed connection")
	}
	bound := Stats(make([]Attempt, 300)).Metrics["failure_iid_upper_95_pct"]
	if bound < .99 || bound > 1 {
		t.Fatal(bound)
	}
}
