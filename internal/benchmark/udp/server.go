package udp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

type State struct {
	*protocol.Session
	mu    sync.Mutex
	next  int
	trial *udpTrial
}

type server struct {
	udp     *net.UDPConn
	current func() *State
}

func Register(ctx context.Context, mux *http.ServeMux, conn *net.UDPConn, current func() *State) {
	s := &server{udp: conn, current: current}
	mux.HandleFunc("/udp/open", s.udpOpen)
	mux.HandleFunc("/udp/run", s.udpRun)
	mux.HandleFunc("/udp/result", s.udpResult)
	drops := platform.EnableUDPDrops(s.udp)
	_ = s.udp.SetReadBuffer(4 << 20)
	go func() {
		var b [udpPayload + 1]byte
		var oob [64]byte
		for ctx.Err() == nil {
			n, m, _, peer, err := s.udp.ReadMsgUDPAddrPort(b[:], oob[:])
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			now := time.Now()
			if n != udpHelloSize && (n < udpSizes[0] || n > udpPayload) {
				continue
			}
			a := s.current()
			if a == nil || a.Context.Err() != nil {
				continue
			}
			if reply := a.udpReceive(b[:n], peer, now, drops, platform.UDPDropCount(oob[:m])); reply {
				// The only responses are a bounded, equal-size challenge and one
				// echo per selected validated sequence number, both to that exact peer.
				_, _ = s.udp.WriteToUDPAddrPort(b[:n], peer)
			}
		}
	}()
}

func (a *State) udpReceive(b []byte, peer netip.AddrPort, now time.Time, drops bool, count uint32) bool {
	u := a
	u.mu.Lock()
	defer u.mu.Unlock()
	t := u.trial
	if t == nil || t.id != [16]byte(b[:16]) || now.After(t.expires) {
		return false
	}
	if n := len(b); n == udpHelloSize {
		if !t.start.IsZero() || t.attempts >= udpAttempts || peer.Addr().String() != a.IP || [16]byte(b[16:]) != [16]byte{} {
			return false
		}
		if t.attempts == 0 {
			t.peer = peer
			t.data.Drops.init(drops, count)
		}
		if peer != t.peer || !a.Take(2*udpHelloSize) {
			return false
		}
		t.attempts++
		copy(b[16:], t.challenge[:])
		return true
	}
	if t.start.IsZero() || now.Before(t.start) || peer != t.peer || !t.spec.up || len(b) != t.spec.size || b[16] != udpUp {
		return false
	}
	event := udpDecode(b, now.Sub(t.start))
	if event.Seq >= t.spec.n {
		return false
	}
	if t.load {
		// Do not let a verified peer spend five minutes of probes in a burst.
		if event.Seq > int(now.Sub(t.start)/udpLoadTick)+2 || t.echoed[event.Seq] {
			return false
		}
		if !a.Take(int64(2 * len(b))) {
			return false
		}
		t.echoed[event.Seq] = true
		b[16] = udpEcho
		return true
	}
	if len(t.data.Up) >= 2*t.spec.n {
		t.overflow = true
		return false
	}
	if !a.Take(int64(len(b))) {
		return false
	}
	t.data.Up = append(t.data.Up, event)
	t.data.Drops.sample(count)
	if t.echoed == nil || event.Seq%udpEchoEvery != 0 || t.echoed[event.Seq] || !a.Take(int64(len(b))) {
		return false
	}
	t.echoed[event.Seq] = true
	b[16] = udpEcho
	return true
}

// Recheck the session identity when acquiring current: a session can expire
// between the outer HTTPS middleware and the handler.
func (s *server) udpSession(w http.ResponseWriter, r *http.Request) *State {
	a := s.current()
	if a == nil || a.Context.Err() != nil || r.Header.Get("Authorization") != "Bearer "+a.Token {
		http.Error(w, "expired session", http.StatusUnauthorized)
		return nil
	}
	w.Header().Set("Cache-Control", "no-store")
	return a
}

func (s *server) udpOpen(w http.ResponseWriter, r *http.Request) {
	a := s.udpSession(w, r)
	if a == nil {
		return
	}
	index, err := strconv.Atoi(r.URL.Query().Get("stage"))
	if err != nil || index < 0 || index > udpStages {
		http.Error(w, "bad UDP stage", 400)
		return
	}
	u := a
	u.mu.Lock()
	// A congested upload may skip its remaining steps, never repeat them.
	skipSteps := index == udpFirstDown && u.next > udpFirstUp && u.next < udpFirstDown
	skipToLoad := index == udpStages && u.next > udpFirstDown && u.next < udpStages
	if u.trial != nil || (index != u.next && !skipSteps && !skipToLoad) {
		u.mu.Unlock()
		http.Error(w, "out-of-order UDP stage", 409)
		return
	}
	t := &udpTrial{expires: time.Now().Add(5 * time.Second), load: index == udpStages}
	if t.load {
		t.spec = udpSpec{size: 64, n: udpLoadCount, duration: udpLoadCount * udpLoadTick, up: true}
	} else {
		t.spec = udpStage(a.Plan, index)
	}
	rand.Read(t.id[:])
	rand.Read(t.challenge[:])
	u.next = index + 1
	u.trial = t
	u.mu.Unlock()
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(t.id[:])
}

func (s *server) udpRun(w http.ResponseWriter, r *http.Request) {
	a := s.udpSession(w, r)
	if a == nil {
		return
	}
	u := a
	u.mu.Lock()
	t := u.trial
	if t == nil || !t.start.IsZero() || t.attempts == 0 || time.Now().After(t.expires) || r.Header.Get("X-UDP-Proof") != hex.EncodeToString(t.challenge[:]) {
		u.mu.Unlock()
		http.Error(w, "invalid UDP proof", 403)
		return
	}
	spec := t.spec
	if spec.rate == 0 {
		t.echoed = make([]bool, spec.n)
	}
	if spec.up && !t.load {
		t.data.Up = make([]udpEvent, 0, spec.n)
	}
	t.start = time.Now()
	t.expires = t.start.Add(spec.duration + 15*time.Second)
	u.mu.Unlock()
	ctx, cancel := context.WithDeadline(r.Context(), t.expires)
	defer cancel()
	stop := context.AfterFunc(a.Context, cancel)
	defer stop()
	// Headers start the independent client sender; the response body is a
	// completion marker, not an estimate of how long the peer took to send.
	w.Header().Set("Content-Type", "application/octet-stream")
	if http.NewResponseController(w).Flush() != nil {
		return
	}
	var sent udpTx
	if spec.down {
		if s.udp.SetWriteDeadline(t.expires) != nil {
			return
		}
		defer s.udp.SetWriteDeadline(time.Time{})
		var err error
		sent, err = udpSend(ctx, spec, t.id, udpDown, t.start, func(b []byte) error {
			if !a.Take(int64(len(b))) {
				return errors.New("UDP budget exhausted")
			}
			_, err := s.udp.WriteToUDPAddrPort(b, t.peer)
			return err
		})
		if err != nil {
			return
		}
	}
	u.mu.Lock()
	t.data.Down = sent
	t.finished = true
	u.mu.Unlock()
	_, _ = w.Write([]byte("ok"))
}

func (s *server) udpResult(w http.ResponseWriter, r *http.Request) {
	a := s.udpSession(w, r)
	if a == nil {
		return
	}
	u := a
	u.mu.Lock()
	t := u.trial
	if t == nil || t.load || !t.finished || time.Now().After(t.expires) || r.Header.Get("X-UDP-Proof") != hex.EncodeToString(t.challenge[:]) {
		u.mu.Unlock()
		http.Error(w, "incomplete UDP stage", 409)
		return
	}
	u.trial = nil
	u.mu.Unlock()
	if t.overflow {
		http.Error(w, "excess UDP duplicates", 409)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(t.data)
}

// Schedule against an absolute monotonic timeline. A delayed wakeup can batch
// packets, but a long stall must not cause an unlimited catch-up burst. A
// skipped load slot never acquires a sequence number and is not network loss.
