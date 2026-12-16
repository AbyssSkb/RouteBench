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
	mu       sync.Mutex
	next     int
	trial    *trial
	stopping bool
	traces   [stageCount]protocol.UDPServerTrace
	opened   [stageCount]bool
	// Only a completed trial can authorize its immediate successor. Reuse
	// never renews the lease or changes the verified address.
	peer          netip.AddrPort
	proof         string
	verifiedUntil time.Time
	lastDrops     uint32
	dropsEnabled  bool
}

func (a *State) Traces() map[int]protocol.UDPServerTrace {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[int]protocol.UDPServerTrace)
	for i, opened := range a.opened {
		if opened {
			trace := a.traces[i]
			if trace.SocketDrops != nil {
				count := *trace.SocketDrops
				trace.SocketDrops = &count
			}
			out[i] = trace
		}
	}
	return out
}

type server struct {
	udp     *net.UDPConn
	buffers *socketBuffers
	current func() *State
}

func Register(ctx context.Context, mux *http.ServeMux, conn *net.UDPConn, current func() *State) {
	s := &server{udp: conn, current: current, buffers: configureBuffers(conn, true, false)}
	mux.HandleFunc("/udp/open", s.open)
	mux.HandleFunc("/udp/run", s.run)
	mux.HandleFunc("/udp/result", s.result)
	drops := platform.EnableUDPDrops(s.udp)
	go func() {
		var b [payloadSize + 1]byte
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
			if n != helloSize && (n < payloadSizes[0] || n > payloadSize) {
				continue
			}
			a := s.current()
			if a == nil || a.Context.Err() != nil {
				continue
			}
			if reply := a.receive(b[:n], peer, now, drops, platform.UDPDropCount(oob[:m])); reply {
				// The only responses are a bounded, equal-size challenge and one
				// echo per selected validated sequence number, both to that exact peer.
				_, err := s.udp.WriteToUDPAddrPort(b[:n], peer)
				if n == helloSize {
					a.mu.Lock()
					if t := a.trial; t != nil && t.id == [16]byte(b[:16]) {
						if err != nil {
							a.traces[t.index].WriteErrors++
						} else {
							a.traces[t.index].Replies++
						}
					}
					a.mu.Unlock()
				}
			}
		}
	}()
}

func (a *State) receive(b []byte, peer netip.AddrPort, now time.Time, drops bool, count uint32) bool {
	u := a
	u.mu.Lock()
	defer u.mu.Unlock()
	t := u.trial
	if t == nil || t.id != [16]byte(b[:16]) {
		return false
	}
	a.lastDrops, a.dropsEnabled = count, drops
	if len(b) == helloSize {
		trace := &a.traces[t.index]
		trace.Received++
		if now.After(t.expires) {
			trace.Expired = true
			return false
		}
		if peer.Addr().String() != a.IP || t.peer.IsValid() && peer != t.peer {
			trace.PeerMismatch = true
			return false
		}
		if t.reused || !t.start.IsZero() || t.attempts >= challengeAttempts || [16]byte(b[16:]) != [16]byte{} {
			return false
		}
		if t.attempts == 0 {
			t.peer = peer
			t.data.Drops.init(drops, count)
		}
		if !a.Take(2 * helloSize) {
			return false
		}
		t.attempts++
		copy(b[16:], t.challenge[:])
		return true
	}
	if t.start.IsZero() || now.Before(t.start) || now.After(t.expires) || peer != t.peer || !t.spec.up || len(b) != t.spec.size || b[16] != uploadPacket {
		return false
	}
	t.data.Drops.sample(count)
	a.traces[t.index].SocketDrops = t.data.Drops.Observed
	event := decode(b, now.Sub(t.start))
	if event.Seq >= t.spec.n {
		return false
	}
	if t.load {
		// Only admit sequence numbers due by now, allowing two ticks of jitter.
		if event.Seq > int(now.Sub(t.start)/loadTick)+2 || t.echoed[event.Seq] {
			return false
		}
		if !a.Take(int64(2 * len(b))) {
			return false
		}
		t.echoed[event.Seq] = true
		b[16] = echoPacket
		return true
	}
	if len(t.data.UploadReceipts) >= 2*t.spec.n {
		t.overflow = true
		return false
	}
	if !a.Take(int64(len(b))) {
		return false
	}
	t.data.UploadReceipts = append(t.data.UploadReceipts, event)
	if t.echoed == nil || event.Seq%echoEvery != 0 || t.echoed[event.Seq] || !a.Take(int64(len(b))) {
		return false
	}
	t.echoed[event.Seq] = true
	b[16] = echoPacket
	return true
}

// Recheck the session identity when acquiring current: a session can expire
// between the outer HTTPS middleware and the handler.
func (s *server) session(w http.ResponseWriter, r *http.Request) *State {
	a := s.current()
	if a == nil || a.Context.Err() != nil || r.Header.Get("Authorization") != "Bearer "+a.Token {
		http.Error(w, "expired session", http.StatusUnauthorized)
		return nil
	}
	w.Header().Set("Cache-Control", "no-store")
	return a
}

func (s *server) open(w http.ResponseWriter, r *http.Request) {
	a := s.session(w, r)
	if a == nil {
		return
	}
	index, err := strconv.Atoi(r.URL.Query().Get("stage"))
	if err != nil || index < 0 || index >= stageCount {
		http.Error(w, "bad UDP stage", 400)
		return
	}
	u := a
	u.mu.Lock()
	// A congested upload may skip its remaining steps, never repeat them.
	skipSteps := index == firstDownload && u.next > firstUpload && u.next < firstDownload
	nextStage := u.trial == nil && (index == u.next || skipSteps)
	// Either phase boundary permanently retires all earlier stages, even
	// when a baseline or the load probe failed before opening its socket.
	startPhase := (index == loadStage || index == firstUpload) && index >= u.next
	// An explicit recovery retires a failed slot even if its open request
	// never reached us. It can only advance, never retry a payload.
	resume := r.URL.Query().Get("resume") == "1" && index >= u.next &&
		(index < loadStage || index <= u.next+1 || index == firstDownload || index == firstUpload+1 && u.next <= firstUpload)
	if u.stopping || (!nextStage && !startPhase && !resume) {
		u.mu.Unlock()
		http.Error(w, "out-of-order UDP stage", 409)
		return
	}
	old := u.trial
	t := &trial{index: index, spec: stageAt(a.Plan, index), load: index == loadStage}
	if nextStage && index == u.next && !resume && index != firstDownload && index != firstUpload && !t.load &&
		u.proof != "" && r.Header.Get("X-UDP-Proof") == u.proof && time.Until(u.verifiedUntil) >= 5*time.Second {
		t.reused = true
		t.peer = u.peer
		t.data.Drops.init(u.dropsEnabled, u.lastDrops)
	}
	u.proof = ""
	u.opened[index] = true
	u.next = index + 1
	u.trial = t
	if old != nil && old.cancel != nil {
		// Reserve the new slot but admit no traffic until the previous
		// sender has restored the shared socket deadline.
		u.stopping = true
		old.cancel()
		// Interrupt a blocked socket write as well as the pacing timer.
		_ = s.udp.SetWriteDeadline(time.Now())
		u.mu.Unlock()
		select {
		case <-old.done:
		case <-r.Context().Done():
			return
		case <-time.After(time.Second):
			http.Error(w, "previous UDP sender did not stop", http.StatusServiceUnavailable)
			return
		}
		u.mu.Lock()
		if u.trial != t {
			u.mu.Unlock()
			http.Error(w, "superseded UDP stage", http.StatusConflict)
			return
		}
	}
	t.expires = time.Now().Add(5 * time.Second)
	rand.Read(t.id[:])
	rand.Read(t.challenge[:])
	u.mu.Unlock()
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(t.id[:])
	if t.reused {
		_, _ = w.Write(t.challenge[:])
	}
}

func (s *server) run(w http.ResponseWriter, r *http.Request) {
	a := s.session(w, r)
	if a == nil {
		return
	}
	u := a
	u.mu.Lock()
	t := u.trial
	if t == nil || u.stopping || t.expires.IsZero() || !t.start.IsZero() || (!t.reused && t.attempts == 0) || r.Header.Get("X-UDP-Proof") != hex.EncodeToString(t.challenge[:]) {
		u.mu.Unlock()
		http.Error(w, "invalid UDP proof", 403)
		return
	}
	if time.Now().After(t.expires) || t.reused && !time.Now().Before(u.verifiedUntil) {
		u.traces[t.index].Expired = true
		// A late challenge response is a stage failure, not a revoked session.
		u.trial = nil
		u.mu.Unlock()
		http.Error(w, "UDP address verification expired", http.StatusConflict)
		return
	}
	spec := t.spec
	if spec.rate == 0 {
		t.echoed = make([]bool, spec.n)
	}
	if spec.up && !t.load {
		t.data.UploadReceipts = make([]packetEvent, 0, spec.n)
	}
	t.start = time.Now()
	if !t.reused {
		u.verifiedUntil = t.start.Add(15 * time.Second)
	}
	t.expires = t.start.Add(spec.duration + 15*time.Second)
	u.mu.Unlock()
	// Headers start the independent client sender; the response body is a
	// completion marker, not an estimate of how long the peer took to send.
	w.Header().Set("Content-Type", "application/octet-stream")
	err := http.NewResponseController(w).Flush()
	var sent transmission
	if err == nil && spec.down {
		sent, err = s.sendDown(r.Context(), a, t)
	}
	u.mu.Lock()
	if u.trial != t {
		u.mu.Unlock()
		return
	}
	if err != nil {
		u.trial = nil
		u.mu.Unlock()
		return
	}
	t.data.Download = sent
	t.finished = true
	u.mu.Unlock()
	_, _ = w.Write([]byte("ok"))
}

func (s *server) sendDown(parent context.Context, a *State, t *trial) (transmission, error) {
	a.mu.Lock()
	// An open can supersede this trial while the HTTP flush is blocked.
	if a.trial != t {
		a.mu.Unlock()
		return transmission{}, context.Canceled
	}
	if err := s.udp.SetWriteDeadline(t.expires); err != nil {
		a.mu.Unlock()
		return transmission{}, err
	}
	ctx, cancel := context.WithDeadline(parent, t.expires)
	stop := context.AfterFunc(a.Context, cancel)
	t.cancel, t.done = cancel, make(chan struct{})
	a.mu.Unlock()

	sent, err := send(ctx, t.spec, t.id, downloadPacket, t.start, func(b []byte) error {
		if !a.Take(int64(len(b))) {
			return errors.New("UDP budget exhausted")
		}
		_, err := s.udp.WriteToUDPAddrPort(b, t.peer)
		return err
	})
	stop()
	cancel()

	// The deadline is socket-wide. Restore it before admitting a successor.
	a.mu.Lock()
	_ = s.udp.SetWriteDeadline(time.Time{})
	t.cancel = nil
	a.stopping = false
	close(t.done)
	a.mu.Unlock()
	return sent, err
}

func (s *server) result(w http.ResponseWriter, r *http.Request) {
	a := s.session(w, r)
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
	if !t.overflow {
		u.peer, u.proof = t.peer, r.Header.Get("X-UDP-Proof")
	}
	u.mu.Unlock()
	if t.overflow {
		http.Error(w, "excess UDP duplicates", 409)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	t.data.Buffers = s.buffers
	_ = json.NewEncoder(w).Encode(t.data)
}
