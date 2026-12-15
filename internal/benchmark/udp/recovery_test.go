package udp

import (
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func recoveryServer(t *testing.T) *server {
	a := &State{Session: &protocol.Session{
		Context: t.Context(), IP: "127.0.0.1", Token: "test", Plan: protocol.Standard,
		Take: func(int64) bool { return true },
	}}
	return &server{current: func() *State { return a }}
}

func recoveryRequest(path, proof string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/udp/"+path, nil)
	r.Header.Set("Authorization", "Bearer test")
	r.Header.Set("X-UDP-Proof", proof)
	return r
}

func recoveryOpen(t *testing.T, s *server, stage, want int) [16]byte {
	t.Helper()
	w := httptest.NewRecorder()
	s.udpOpen(w, recoveryRequest("open?stage="+strconv.Itoa(stage), ""))
	if w.Code != want {
		t.Fatalf("open stage %d: got %d, want %d", stage, w.Code, want)
	}
	if want != http.StatusOK {
		return [16]byte{}
	}
	return [16]byte(w.Body.Bytes())
}

func recoveryProof(t *testing.T, s *server, peer netip.AddrPort, id [16]byte) string {
	t.Helper()
	var hello [udpHelloSize]byte
	copy(hello[:], id[:])
	if !s.current().udpReceive(hello[:], peer, time.Now(), false, 0) {
		t.Fatal("no UDP challenge")
	}
	return hex.EncodeToString(hello[16:])
}

func TestUDPLoadAfterInterruptedStage(t *testing.T) {
	peer := netip.MustParseAddrPort("127.0.0.1:9000")
	for _, failure := range []string{"before open", "lost challenge", "lost run", "expired challenge", "flush error"} {
		t.Run(failure, func(t *testing.T) {
			s := recoveryServer(t)
			var old [16]byte
			var proof string
			if failure != "before open" {
				old = recoveryOpen(t, s, 0, 200)
				recoveryOpen(t, s, 0, 409)
				recoveryOpen(t, s, 1, 409)
				if failure != "lost challenge" {
					proof = recoveryProof(t, s, peer, old)
				}
			}
			switch failure {
			case "expired challenge":
				s.current().trial.expires = time.Now().Add(-time.Second)
				w := httptest.NewRecorder()
				s.udpRun(w, recoveryRequest("run", proof))
				if w.Code != http.StatusConflict {
					t.Fatalf("expired challenge rejected the session: %d", w.Code)
				}
			case "flush error":
				// Hide Flusher to fail the control response before sending.
				s.udpRun(struct{ http.ResponseWriter }{httptest.NewRecorder()}, recoveryRequest("run", proof))
			}

			id := recoveryOpen(t, s, udpStages, 200)
			for _, stage := range []int{0, 1, udpStages} {
				recoveryOpen(t, s, stage, 409)
			}
			var hello [udpHelloSize]byte
			copy(hello[:], old[:])
			if s.current().udpReceive(hello[:], peer, time.Now(), false, 0) {
				t.Fatal("abandoned challenge still active")
			}
			fresh := recoveryProof(t, s, peer, id)
			w := httptest.NewRecorder()
			s.udpRun(w, recoveryRequest("run", proof))
			if w.Code != http.StatusForbidden {
				t.Fatal("load accepted stale or absent proof")
			}
			w = httptest.NewRecorder()
			s.udpRun(w, recoveryRequest("run", fresh))
			if w.Body.String() != "ok" {
				t.Fatal("could not start load probe", w.Code)
			}
			var probe [64]byte
			copy(probe[:], id[:])
			probe[16] = udpUp
			if !s.current().udpReceive(probe[:], peer, time.Now(), false, 0) || probe[16] != udpEcho {
				t.Fatal("missing load echo")
			}
		})
	}
}

type openDuringFlush struct {
	*httptest.ResponseRecorder
	open func()
}

func (w openDuringFlush) Flush() {
	w.ResponseRecorder.Flush()
	w.open()
}

func TestUDPLoadSupersedesPendingRun(t *testing.T) {
	s := recoveryServer(t)
	peer := netip.MustParseAddrPort("127.0.0.1:9000")
	proof := recoveryProof(t, s, peer, recoveryOpen(t, s, 0, 200))
	var id [16]byte
	w := openDuringFlush{httptest.NewRecorder(), func() {
		id = recoveryOpen(t, s, udpStages, 200)
	}}
	s.udpRun(w, recoveryRequest("run", proof))
	if w.Body.Len() != 0 {
		t.Fatal("abandoned control request reported success")
	}
	recoveryProof(t, s, peer, id)
}

func TestUDPLoadStopsActiveSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := recoveryServer(t)
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		s.udp = conn
		peer := conn.LocalAddr().(*net.UDPAddr).AddrPort()
		old := recoveryOpen(t, s, 0, 200)
		proof := recoveryProof(t, s, peer, old)
		var charged int64
		s.current().Take = func(n int64) bool { charged += n; return true }
		w := httptest.NewRecorder()
		go s.udpRun(w, recoveryRequest("run", proof))
		synctest.Wait() // The sender is waiting for the second packet's slot.

		r := recoveryRequest("open?stage="+strconv.Itoa(udpStages), "")
		r.Header.Set("Authorization", "Bearer wrong")
		denied := httptest.NewRecorder()
		s.udpOpen(denied, r)
		time.Sleep(protocol.Standard.UDPTick)
		synctest.Wait()
		if denied.Code != http.StatusUnauthorized || charged != int64(2*udpSizes[0]) {
			t.Fatal("unauthorized open interrupted the active sender", denied.Code, charged)
		}

		id := recoveryOpen(t, s, udpStages, 200)
		time.Sleep(2 * protocol.Standard.UDPTick)
		synctest.Wait()
		var stale [64]byte
		copy(stale[:], old[:])
		stale[16] = udpUp
		if s.current().udpReceive(stale[:], peer, time.Now(), false, 0) || charged != int64(2*udpSizes[0]) || w.Body.Len() != 0 {
			t.Fatal("abandoned transfer continued or reported success", charged, w.Body.String())
		}
		var hello [udpHelloSize]byte
		copy(hello[:], id[:])
		if !s.current().udpReceive(hello[:], peer, time.Now(), false, 0) {
			t.Fatal("no load challenge after cancellation")
		}
		if _, err := conn.WriteToUDPAddrPort(hello[:], peer); err != nil {
			t.Fatal("abandoned sender left a stale socket deadline", err)
		}
	})
}
