package udp

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func TestUDPLossRunsAndTiming(t *testing.T) {
	// Receive sequences 2, 1, 1, 5. Clock offset is deliberately negative;
	// IPDV must use send order, and must not span the gap at 3 and 4.
	tx := transmission{SentNS: []int64{100, 110, 120, 130, 140, 150, 160, 170}, DurationNS: 80}
	rx := []packetEvent{{2, 120, 12}, {1, 110, 20}, {1, 110, 21}, {5, 150, 42}}
	x, err := analyze(stageSpec{n: 8}, tx, rx)
	if err != nil {
		t.Fatal(err)
	}
	if x.loss() != 62.5 || x.bursts != 2 || x.longest != 2 || x.reordered != 1 || x.duplicates != 1 || x.rxGap != 22 {
		t.Fatalf("incorrect accounting: %+v", x)
	}
	if len(x.absIPDV) != 1 || x.absIPDV[0] != 18 || len(x.pdv) != 3 || x.pdv[0] != 18 || x.pdv[1] != 0 || x.pdv[2] != 0 {
		t.Fatalf("unexpected variation: %+v", x)
	}
}

func TestStepLossBoundariesPreserveMeasurements(t *testing.T) {
	spec := stageSpec{rate: 1, size: 1200, n: 100, duration: 960 * time.Millisecond, up: true}
	s := sample{observations: &observations{}}
	s.Upload.DurationNS = int64(spec.duration)
	for i := range spec.n {
		ns := int64(i) * int64(spec.duration) / int64(spec.n)
		s.Upload.SentNS = append(s.Upload.SentNS, ns)
		s.UploadReceipts = append(s.UploadReceipts, packetEvent{i, ns, ns + 100})
	}
	for _, lost := range []int{0, 5, 6, 19, 20, 100} {
		s.UploadReceipts = s.UploadReceipts[:spec.n-lost]
		r := report.NewResult()
		var ladder escalation
		stop, err := ladder.recordStep(&r, spec, s, "UDP upload 1 Mbps")
		if err != nil || stop != (lost >= 20) || r.Metrics["upload.1.loss_pct"] != float64(lost) {
			t.Fatalf("lost %d: stop=%v err=%v metrics=%v", lost, stop, err, r.Metrics)
		}
		if rate, ok := r.Metrics["upload.1.received_mbps"]; !ok || math.Abs(rate-float64(100-lost)/100) > 1e-9 {
			t.Fatalf("lost %d: received %v Mbps", lost, rate)
		}
	}
}

func TestConsecutiveLossAndRecovery(t *testing.T) {
	var ladder escalation
	r := report.NewResult()
	for i, lost := range []int{6, 5, 6, 7} {
		rate := protocol.UDPStepMbps[i]
		spec := stageSpec{rate: rate, size: 1200, n: 100, duration: 960 * time.Millisecond / time.Duration(rate), down: true}
		s := sample{observations: &observations{}}
		s.Download.DurationNS = int64(spec.duration)
		for j := range spec.n {
			ns := int64(j) * int64(spec.duration) / int64(spec.n)
			s.Download.SentNS = append(s.Download.SentNS, ns)
			if j < spec.n-lost {
				s.DownloadReceipts = append(s.DownloadReceipts, packetEvent{j, ns, ns + 100})
			}
		}
		stop, err := ladder.recordStep(&r, spec, s, "UDP download")
		if err != nil || stop != (i == 3) {
			t.Fatalf("%d Mbps: loss=%d stop=%v err=%v", rate, lost, stop, err)
		}
	}
	if r.Metrics["download.25.loss_pct"] != 7 || len(r.Warnings) != 1 {
		t.Fatalf("lost terminal measurement or incorrect stop warning: %+v", r)
	}
}

func TestUDPSenderShortfallIsNotLoss(t *testing.T) {
	r := report.NewResult()
	spec := stageSpec{rate: 1, size: 1200, n: 100, duration: time.Second, up: true}
	tx := transmission{SentNS: []int64{0, 100}, DurationNS: int64(time.Second)}
	rx := []packetEvent{{0, 0, 100}, {1, 100, 200}}
	x, limited, err := recordStream(&r, "upload.1.", "UDP upload 1 Mbps", spec, tx, rx, socketDrops{})
	if err != nil || !limited || x.loss() != 0 || r.Metrics["upload.1.unsent"] != 98 {
		t.Fatalf("shortfall charged to network: %v %+v", err, r)
	}
	if math.Abs(r.Metrics["upload.1.loss_iid_upper_95_pct"]-100*(1-math.Sqrt(.05))) > 1e-9 {
		t.Fatal("upper bound not based on actual sends")
	}
	for _, bad := range []packetEvent{{2, 200, 200}, {1, 99, 200}, {1, 100, 90}} {
		rx[1] = bad
		if _, err := analyze(spec, tx, rx); err == nil {
			t.Errorf("accepted contradictory receipt: %+v", bad)
		}
	}
}

func TestUDPPeerBindingAndReplay(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:9000")
	other := netip.MustParseAddrPort("192.0.2.1:9001")
	now := time.Now()
	trial := &trial{id: [16]byte{1}, challenge: [16]byte{2}, expires: now.Add(time.Second), spec: stageSpec{size: 64, up: true, n: 5, duration: time.Second}}
	a := &State{Session: &protocol.Session{Context: context.Background(), IP: "192.0.2.1", Token: "test", Take: func(int64) bool { return true }}, trial: trial}
	s := server{current: func() *State { return a }}
	var b [64]byte
	b[0] = 1
	if a.receive(b[:32], netip.MustParseAddrPort("192.0.2.2:9000"), now, false, 0) {
		t.Fatal("challenge sent to another IP")
	}
	if !a.receive(b[:32], peer, now, false, 0) {
		t.Fatal("bound peer did not get a challenge")
	}
	proof := hex.EncodeToString(b[16:32])
	clear(b[16:])
	if a.receive(b[:32], other, now, false, 0) {
		t.Fatal("bound UDP port replaced")
	}
	run := func(p string) int {
		req := httptest.NewRequest(http.MethodGet, "/udp/run", nil)
		req.Header.Set("Authorization", "Bearer test")
		req.Header.Set("X-UDP-Proof", p)
		w := httptest.NewRecorder()
		s.run(w, req)
		return w.Code
	}
	if run("wrong") == 200 {
		t.Fatal("started sending without proof of receipt")
	}
	if run(proof) != 200 || run(proof) == 200 {
		t.Fatal("proof should be single-use")
	}
	b[16] = uploadPacket
	if a.receive(b[:], other, time.Now(), false, 0) {
		t.Fatal("echoed to another port")
	}
	if !a.receive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("first echo missing")
	}
	b[16] = uploadPacket
	if a.receive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("replayed echo")
	}
	binary.BigEndian.PutUint32(b[17:], 5)
	if a.receive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("out-of-range echo")
	}
}

func TestUDPBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spec := stageSpec{size: 1200, n: 100, rate: 10, duration: 96 * time.Millisecond}
		var rx []packetEvent
		calls := 0
		tx, err := send(t.Context(), spec, [16]byte{}, uploadPacket, time.Now(), func(b []byte) error {
			calls++
			if calls <= 3 {
				return &net.OpError{Op: "write", Net: "udp4", Err: os.NewSyscallError("write", syscall.ENOBUFS)}
			}
			seq := int(binary.BigEndian.Uint32(b[17:]))
			ns := int64(binary.BigEndian.Uint64(b[21:]))
			rx = append(rx, packetEvent{seq, ns, ns + 100})
			return nil
		})
		if err != nil || tx.BufferErrors != 3 || len(rx) == 0 || len(rx) >= spec.n-3 {
			t.Fatal("did not back off and resume", err, tx.BufferErrors, len(rx))
		}
		r := report.NewResult()
		x, limited, err := recordStream(&r, "upload.10.", "UDP upload 10 Mbps", spec, tx, rx, socketDrops{})
		if err != nil || !limited || x.loss() != 0 || r.Metrics["upload.10.unsent"] != float64(spec.n-len(rx)) || r.Metrics["upload.10.buffer_errors"] != 3 {
			t.Fatal(err, r.Metrics)
		}
		tx, err = send(t.Context(), spec, [16]byte{}, uploadPacket, time.Now(), func([]byte) error { return syscall.ENOBUFS })
		if err != nil || len(tx.SentNS) != 0 {
			t.Fatal("unexpected successful sends", err)
		}
		r = report.NewResult()
		_, _, err = recordStream(&r, "upload.10.", "UDP upload 10 Mbps", spec, tx, nil, socketDrops{})
		if _, ok := r.Metrics["upload.10.loss_pct"]; ok || err == nil || r.Metrics["upload.10.unsent"] != 100 {
			t.Fatal("false loss denominator")
		}
		_, err = send(t.Context(), spec, [16]byte{}, uploadPacket, time.Now(), func([]byte) error { return syscall.EACCES })
		if !errors.Is(err, syscall.EACCES) {
			t.Fatal("unrelated send error hidden")
		}
	})
}
