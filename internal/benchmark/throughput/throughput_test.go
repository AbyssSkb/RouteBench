package throughput

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/tcp"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func TestBulkRejectsReplayAndSkippedStages(t *testing.T) {
	var b State
	if b.claim(-1, 0) || b.claim(1, 0) || b.claim(0, -1) || b.claim(0, 1) {
		t.Fatal("accepted invalid or out-of-order stream")
	}
	if !b.claim(0, 0) || b.claim(0, 0) || b.claim(1, 0) {
		t.Fatal("stream replay or overlapping stages")
	}
	b.finish(1)
	if b.claim(0, 0) || !b.claim(1, 0) {
		t.Fatal("completed stage was not sealed")
	}
}

func TestBulkTruncatedPayloadAndQuota(t *testing.T) {
	p := protocol.Plan{Warmup: time.Second, Window: time.Second, Bin: time.Second}
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	var reserved int64
	input := bytes.NewReader([]byte{0, 1, 2, 3})
	rx, err := bulkReceive(conn, input, time.Now(), p, func(n int64) bool { reserved += n; return true })
	if !errors.Is(err, io.EOF) || reserved != bulkBlock || rx.Bytes != 3 {
		t.Fatalf("truncated upload: err=%v reserved=%d received=%d", err, reserved, rx.Bytes)
	}
	input.Reset([]byte{0, 1, 2, 3})
	_, err = bulkReceive(conn, input, time.Now(), p, func(int64) bool { return false })
	if err == nil || input.Len() != 3 {
		t.Fatal("received unreserved upload payload")
	}
}

func TestBulkGoodputCombinesSimultaneousBins(t *testing.T) {
	// Two streams stall in alternate bins. Aggregate service is steady until
	// their shared stall; the zero bin belongs in the lower tail and mean.
	streams := []bulkStream{
		{Rx: bulkRx{Bins: []int64{125000, 0, 125000, 0}}, Tx: bulkTx{TCP: &platform.TCPCounters{SentBytes: 500, RetransBytes: 10, DataSegments: 10, RetransSegments: 1}}},
		{Rx: bulkRx{Bins: []int64{0, 125000, 0, 0}}, Tx: bulkTx{TCP: &platform.TCPCounters{SentBytes: 1500, RetransBytes: 10, DataSegments: 40, RetransSegments: 1}}},
	}
	r := report.NewResult()
	bulkRates(&r, "download.parallel", "Four-stream download", streams, time.Second)
	for key, want := range map[string]float64{
		"mean_mbps": .75, "p10_mbps": 0, "p50_mbps": 1, "p90_mbps": 1,
		"tcp_retransmitted_bytes_pct": 1, "tcp_retransmitted_segments_pct": 4,
	} {
		if v, ok := r.Metrics["download.parallel."+key]; !ok || v != want {
			t.Errorf("%s = %v, want %v", key, v, want)
		}
	}
	streams[1].Tx.TCP = nil
	r = report.NewResult()
	bulkRates(&r, "download.parallel", "Four-stream download", streams, time.Second)
	for _, key := range []string{"tcp_retransmitted_bytes_pct", "tcp_retransmitted_segments_pct"} {
		if _, ok := r.Metrics["download.parallel."+key]; ok || len(r.Warnings) == 0 {
			t.Errorf("partial retransmission counters reported as complete: %s", key)
		}
	}
}

func TestBulkRecoveryRequiresConsecutiveSuccesses(t *testing.T) {
	probes := []tcp.Attempt{{ElapsedMS: 5}, {OffsetMS: 500, ElapsedMS: 5}, {OffsetMS: 1000, Failure: "timeout"}, {OffsetMS: 1500, ElapsedMS: 4}, {OffsetMS: 2000, ElapsedMS: 4}, {OffsetMS: 2500, ElapsedMS: 5}}
	if _, ok := bulkRecovery(probes[:5], 5); ok {
		t.Fatal("premature recovery after a timeout")
	}
	if ms, ok := bulkRecovery(probes, 5); !ok || ms != 2505 {
		t.Fatalf("recovery = %v, %v", ms, ok)
	}
}

func TestAbandonAfterDrainOnly(t *testing.T) {
	var b State
	if !b.claim(0, 0) {
		t.Fatal("initial stream")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if b.abandon(ctx, 0) || b.claim(1, 0) {
		t.Fatal("active stream skipped")
	}
	b.release()
	if !b.abandon(t.Context(), 0) || b.claim(0, 0) || !b.claim(1, 0) {
		t.Fatal("stage order or replay protection lost")
	}
	b.release()
}
