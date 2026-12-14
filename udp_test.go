package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestUDPLossRunsAndTiming(t *testing.T) {
	// Receive sequences 2, 1, 1, 5. Clock offset is deliberately negative;
	// IPDV must use send order, and must not span the gap at 3 and 4.
	tx := udpTx{SentNS: []int64{100, 110, 120, 130, 140, 150, 160, 170}, DurationNS: 80}
	rx := []udpEvent{{2, 120, 12}, {1, 110, 20}, {1, 110, 21}, {5, 150, 42}}
	x, err := udpAnalyze(udpSpec{n: 8}, tx, rx)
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

func TestUDPSenderShortfallIsNotLoss(t *testing.T) {
	r := newResult()
	spec := udpSpec{rate: 1, size: 1200, n: 100, duration: time.Second, up: true}
	tx := udpTx{SentNS: []int64{0, 100}, DurationNS: int64(time.Second)}
	rx := []udpEvent{{0, 0, 100}, {1, 100, 200}}
	x, limited, err := r.udpStream("up.", spec, tx, rx, udpDrops{})
	if err != nil || !limited || x.loss() != 0 || r.Metrics["up.unsent"] != 98 {
		t.Fatalf("shortfall charged to network: %v %+v", err, r)
	}
	if math.Abs(r.Metrics["up.loss_iid_upper95_pct"]-100*(1-math.Sqrt(.05))) > 1e-9 {
		t.Fatal("upper bound not based on actual sends")
	}
	for _, bad := range []udpEvent{{2, 200, 200}, {1, 99, 200}, {1, 100, 90}} {
		rx[1] = bad
		if _, err := udpAnalyze(spec, tx, rx); err == nil {
			t.Errorf("accepted contradictory receipt: %+v", bad)
		}
	}
}

func TestUDPPeerBindingAndReplay(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:9000")
	other := netip.MustParseAddrPort("192.0.2.1:9001")
	now := time.Now()
	trial := &udpTrial{id: [16]byte{1}, challenge: [16]byte{2}, expires: now.Add(time.Second), spec: udpSpec{size: 64, up: true, n: 5, duration: time.Second}}
	a := &session{ctx: context.Background(), ip: "192.0.2.1", token: "test", udp: &udpState{trial: trial}, take: func(int64) bool { return true }}
	s := server{current: func() *session { return a }}
	var b [64]byte
	b[0] = 1
	if a.udpReceive(b[:32], netip.MustParseAddrPort("192.0.2.2:9000"), now, false, 0) {
		t.Fatal("challenge sent to another IP")
	}
	if !a.udpReceive(b[:32], peer, now, false, 0) {
		t.Fatal("bound peer did not get a challenge")
	}
	proof := hex.EncodeToString(b[16:32])
	clear(b[16:])
	if a.udpReceive(b[:32], other, now, false, 0) {
		t.Fatal("bound UDP port replaced")
	}
	run := func(p string) int {
		req := httptest.NewRequest(http.MethodGet, "/udp/run", nil)
		req.Header.Set("Authorization", "Bearer test")
		req.Header.Set("X-UDP-Proof", p)
		w := httptest.NewRecorder()
		s.udpRun(w, req)
		return w.Code
	}
	if run("wrong") == 200 {
		t.Fatal("started sending without proof of receipt")
	}
	if run(proof) != 200 || run(proof) == 200 {
		t.Fatal("proof should be single-use")
	}
	b[16] = udpUp
	if a.udpReceive(b[:], other, time.Now(), false, 0) {
		t.Fatal("echoed to another port")
	}
	if !a.udpReceive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("first echo missing")
	}
	b[16] = udpUp
	if a.udpReceive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("replayed echo")
	}
	binary.BigEndian.PutUint32(b[17:], 5)
	if a.udpReceive(b[:], peer, time.Now(), false, 0) {
		t.Fatal("out-of-range echo")
	}
}
