package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestUDPBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spec := udpSpec{size: 1200, n: 100, rate: 10, duration: 96 * time.Millisecond}
		var rx []udpEvent
		calls := 0
		tx, err := udpSend(t.Context(), spec, [16]byte{}, udpUp, time.Now(), func(b []byte) error {
			calls++
			if calls <= 3 {
				return &net.OpError{Op: "write", Net: "udp4", Err: os.NewSyscallError("write", syscall.ENOBUFS)}
			}
			seq := int(binary.BigEndian.Uint32(b[17:]))
			ns := int64(binary.BigEndian.Uint64(b[21:]))
			rx = append(rx, udpEvent{seq, ns, ns + 100})
			return nil
		})
		if err != nil || tx.BufferErrors != 3 || len(rx) == 0 || len(rx) >= spec.n-3 {
			t.Fatal("did not back off and resume", err, tx.BufferErrors, len(rx))
		}
		r := newResult()
		x, limited, err := r.udpStream("up.", spec, tx, rx, udpDrops{})
		if err != nil || !limited || x.loss() != 0 || r.Metrics["up.unsent"] != float64(spec.n-len(rx)) || r.Metrics["up.buffer_errors"] != 3 {
			t.Fatal(err, r.Metrics)
		}
		tx, err = udpSend(t.Context(), spec, [16]byte{}, udpUp, time.Now(), func([]byte) error { return syscall.ENOBUFS })
		if err != nil || len(tx.SentNS) != 0 {
			t.Fatal("unexpected successful sends", err)
		}
		_, _, err = r.udpStream("full.", spec, tx, nil, udpDrops{})
		if _, ok := r.Metrics["full.loss_pct"]; ok || err == nil || r.Metrics["full.unsent"] != 100 {
			t.Fatal("false loss denominator")
		}
		_, err = udpSend(t.Context(), spec, [16]byte{}, udpUp, time.Now(), func([]byte) error { return syscall.EACCES })
		if !errors.Is(err, syscall.EACCES) {
			t.Fatal("unrelated send error hidden")
		}
	})
}

func TestPhaseIsolation(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 32<<30)
	// Exercise real HTTP/2 error handling, then real TLS uploads and HTTPS.
	s.mux.HandleFunc("GET /udp/run", func(w http.ResponseWriter, r *http.Request) { http.Error(w, "UDP control failed", 502) })
	for _, path := range []string{"GET /bulk/0/0", "GET /bulk/4/0"} {
		s.mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) { http.Error(w, "gateway timeout", 504) })
	}
	var logs bytes.Buffer
	r, err := c.run(t.Context(), &logs)
	if err != nil || r.Status != "partial" || r.Phases["udp"].Failure == "" || !strings.Contains(r.Phases["bulk"].Failure, "duplex") {
		t.Fatal(err, r.Status, r.Problems)
	}
	m := r.Phases["bulk"].Metrics
	for _, missing := range []string{"down1.mean_mbps", "down.single_vs_four_pct", "duplex.down.mean_mbps", "duplex.up.drop_vs_single_pct"} {
		if _, ok := m[missing]; ok {
			t.Fatal("invented derived metric", missing)
		}
	}
	if m["up1.mean_mbps"] <= 0 || m["down4.mean_mbps"] <= 0 || r.Phases["https"].Metrics["parallel.load_ms"] <= 0 {
		t.Fatal("did not complete later tests", logs.String())
	}
	if _, err := json.Marshal(r); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetStopsLaterPhases(t *testing.T) {
	c, _ := localPair(t, scaledPlan(), 1)
	r, err := c.run(t.Context(), io.Discard)
	if err == nil || r.Status != "incomplete" || !strings.Contains(err.Error(), "payload budget exhausted") {
		t.Fatal(err, r.Status, r.Problems)
	}
	if _, ok := r.Phases["https"]; ok {
		t.Fatal("session rejection must halt subsequent phases")
	}
}

func TestAbandonAfterDrainOnly(t *testing.T) {
	var b bulkState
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
