package throughput

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func TestDrainProgressAndVerification(t *testing.T) {
	for _, test := range []struct {
		name, phase string
		blocks      int
		finish      bool
		elapsed     time.Duration
	}{
		{"slow but progressing", "", 2, true, 17 * time.Second},
		{"idle", "drain", 0, false, 12 * time.Second},
		{"bounded despite progress", "drain", 3, false, 32 * time.Second},
		{"lost summary", "summary", 1, false, 9 * time.Second},
		{"reset during measurement", "measurement", 0, false, time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, peer := net.Pipe()
				defer conn.Close()
				defer peer.Close()
				p := protocol.Plan{Warmup: time.Second, Window: time.Second, Bin: time.Second}
				epoch := time.Now()
				go func() {
					if err := bulkExpect(peer, 'G'); err != nil {
						t.Error(err)
						return
					}
					peer.Write([]byte{'A'})
					block := make([]byte, bulkBlock+1)
					peer.Write(block)
					time.Sleep(time.Second)
					peer.Write(block)
					if test.phase == "measurement" {
						peer.Close()
						return
					}
					for range test.blocks {
						time.Sleep(8 * time.Second)
						peer.Write(block)
					}
					if !test.finish && test.phase != "summary" {
						return
					}
					peer.Write([]byte{1})
					if err := bulkExpect(peer, 'D'); err != nil {
						t.Error(err)
						return
					}
					if test.finish {
						json.NewEncoder(peer).Encode(bulkTx{Bytes: int64(test.blocks+2) * bulkBlock})
					}
					peer.Close()
				}()
				var s bulkStream
				err := s.run(conn, epoch, p, true)
				if time.Since(epoch) != test.elapsed || s.Verified != test.finish || (err == nil) != test.finish || s.FailurePhase != test.phase {
					t.Fatalf("elapsed %s, stream %+v, error %v", time.Since(epoch), s, err)
				}
				if s.Timeout != (test.phase == "drain") || errors.Is(err, os.ErrDeadlineExceeded) != s.Timeout {
					t.Fatalf("incorrect timeout classification: %+v", s)
				}
				if s.Rx.Bins[0] != bulkBlock || s.Rx.Bytes != int64(2+test.blocks)*bulkBlock {
					t.Fatalf("drain changed goodput or lost evidence: %+v", s.Rx)
				}
			})
		})
	}
}

func TestPartialTransferRates(t *testing.T) {
	ok := bulkStream{Verified: true, Rx: bulkRx{Bins: []int64{125000}}}
	bad := bulkStream{FailurePhase: "summary", Rx: ok.Rx}
	r := report.NewResult()
	duplex := bulkTrial{Stage: "full_duplex", Down: []bulkStream{ok}, Up: []bulkStream{bad}}
	duplex.recordRates(&r, "Full duplex", time.Second)
	parallel := bulkTrial{Stage: "download.parallel", Down: []bulkStream{ok, bad, ok, ok}}
	parallel.recordRates(&r, "Four-stream download", time.Second)
	for _, k := range []string{"full_duplex.download", "download.parallel.streams.0", "download.parallel.streams.2", "download.parallel.streams.3"} {
		if r.Metrics[k+".mean_mbps"] != 1 {
			t.Errorf("lost verified result for %s", k)
		}
	}
	for _, k := range []string{"full_duplex.upload", "download.parallel", "download.parallel.streams.1"} {
		if _, present := r.Metrics[k+".mean_mbps"]; present {
			t.Errorf("reported unverified rate for %s", k)
		}
	}
}
