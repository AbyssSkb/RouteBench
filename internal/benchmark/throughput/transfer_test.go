package throughput

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func TestTransferPartialIO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer conn.Close()
		defer peer.Close()
		go func() {
			var prefix [4]byte
			io.ReadFull(peer, prefix[:])
			peer.Close()
		}()
		tx, err := send(conn, conn, time.Now().Add(time.Second), nil)
		if !errors.Is(err, io.ErrClosedPipe) || tx.Bytes != 3 {
			t.Fatalf("partial write counted framing or lost payload: %+v, %v", tx, err)
		}
		p := protocol.Plan{Warmup: time.Second, Window: time.Second, Bin: time.Second}
		reader := iotest.DataErrReader(bytes.NewReader([]byte{0, 1, 2, 3}))
		in, out := net.Pipe()
		defer in.Close()
		defer out.Close()
		rx, err := receive(in, reader, time.Now().Add(-p.Warmup), p, nil)
		if !errors.Is(err, io.EOF) || rx.Bytes != 3 || rx.Bins[0] != 3 {
			t.Fatalf("lost payload delivered with EOF: %+v, %v", rx, err)
		}
	})
}

func TestUploadBarrierDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer conn.Close()
		defer peer.Close()
		go expectFrame(peer, 'G')
		p := protocol.Plan{Warmup: time.Second, Window: time.Second, Bin: time.Second}
		epoch := time.Now()
		var s stream
		err := s.run(conn, epoch, p, false)
		if !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(epoch) != p.Warmup || s.FailurePhase != "barrier" {
			t.Fatalf("missed warmup: elapsed=%v, stream=%+v, err=%v", time.Since(epoch), s, err)
		}
	})
}

func TestUploadDrainAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer conn.Close()
		defer peer.Close()
		end := time.Now().Add(time.Second)
		conn.SetDeadline(end.Add(drainLimit))
		go func() {
			time.Sleep(drainLimit)
			if _, err := io.CopyN(io.Discard, peer, 1+blockSize); err != nil {
				t.Error(err)
				return
			}
			if err := expectFrame(peer, 1); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(2 * time.Second)
			peer.Write([]byte{'D'})
		}()
		tx, err := send(conn, conn, end, nil)
		if err != nil || tx.Bytes != blockSize {
			t.Fatalf("acknowledgement lost after drain: %+v, %v", tx, err)
		}
	})
}

func TestDownloadSummaryAfterDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer conn.Close()
		defer peer.Close()
		p := protocol.Plan{Warmup: time.Second, Window: time.Second, Bin: time.Second}
		go func() {
			if err := expectFrame(peer, 'G'); err != nil {
				t.Error(err)
				return
			}
			peer.Write([]byte{'A'})
			block := make([]byte, 1+blockSize)
			for _, delay := range []time.Duration{0, 1, 8, 8, 8, 6} {
				time.Sleep(delay * time.Second)
				peer.Write(block)
			}
			peer.Write([]byte{1})
			if err := expectFrame(peer, 'D'); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(2 * time.Second)
			json.NewEncoder(peer).Encode(senderStats{Bytes: 6 * blockSize})
		}()
		var s stream
		if err := s.run(conn, time.Now(), p, true); err != nil || !s.Verified || s.Rx.Bins[0] != blockSize {
			t.Fatalf("late summary changed coverage: %+v, %v", s, err)
		}
	})
}

func TestFailureQueryDuringShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b State
		if !b.claim(0, 0) {
			t.Fatal("claim failed")
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/bulk/failure?stage=0", nil)
		go b.ServeFailure(w, r)
		synctest.Wait()
		b.recordFailure(0, 0, "warmup", errReservation)
		b.release()
		synctest.Wait()
		var failures []serverFailure
		if err := json.Unmarshal(w.Body.Bytes(), &failures); err != nil || len(failures) != 1 || failures[0].Category != errReservation.Error() {
			t.Fatalf("missed failure as data socket closed: %s, %v", w.Body, err)
		}
		if b.claim(1, 0) {
			t.Fatal("diagnostic query advanced a failed stage")
		}
	})
}

func TestServerFailureEvidence(t *testing.T) {
	var b State
	b.recordFailure(0, 0, "barrier", errFrame)
	b.recordFailure(3, 0, "measurement", &net.OpError{Op: "read", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1)}, Err: syscall.ECONNRESET})
	b.recordFailure(3, 1, "drain", errors.New("private path"))
	b.recordFailure(3, 2, "warmup", errReservation)
	server := httptest.NewUnstartedServer(http.HandlerFunc(b.ServeFailure))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	c := &benchmark.Client{HTTP: server.Client(), Base: server.URL}
	run := trial{Up: []stream{{Failure: "local error"}, {}, {}, {Verified: true}}}
	err := withServerFailure(t.Context(), c, 3, &run, syscall.EPIPE)
	if !errors.Is(err, syscall.EPIPE) || !strings.Contains(err.Error(), "server stream 2: warmup: payload reservation failed") {
		t.Fatal(err)
	}
	if run.Up[0].Failure != "local error" || !run.Up[3].Verified || run.Up[3].ServerFailure != nil {
		t.Fatal("diagnostic replaced client evidence or affected a verified sibling")
	}
	for i, want := range []string{"connection reset", "I/O error", "payload reservation failed"} {
		if f := run.Up[i].ServerFailure; f == nil || f.Stream != i || f.Category != want {
			t.Fatalf("stream %d: got %+v", i, f)
		}
	}
}
