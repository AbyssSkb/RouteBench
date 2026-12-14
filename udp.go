package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"time"
)

var udpSizes = [...]int{64, 512, 1200}
var udpRates = [...]int{1, 5, 10, 25, 50, 100}

const (
	udpFirstUp   = len(udpSizes)
	udpFirstDown = udpFirstUp + len(udpRates)
	udpStages    = udpFirstDown + len(udpRates)
	udpPayload   = 1200
	udpEchoEvery = 5
	udpHelloSize = 32
	udpAttempts  = 3
	// Data header: per-stage ID, direction, zero-based sequence, monotonic offset.
	udpHeader      = 16 + 1 + 4 + 8
	udpUp     byte = 1
	udpDown   byte = 2
	udpEcho   byte = 3
)

type udpSpec struct {
	size, rate, n int
	duration      time.Duration
	up, down      bool
}

func udpStage(p plan, index int) udpSpec {
	if index < udpFirstUp {
		return udpSpec{udpSizes[index], 0, p.UDPPackets, p.UDPTick * time.Duration(p.UDPPackets), true, true}
	}
	rate := udpRates[(index-udpFirstUp)%len(udpRates)]
	const bits = udpPayload * 8
	n := max(1, int((int64(rate)*p.StepTime.Nanoseconds()+bits*500)/(bits*1000)))
	return udpSpec{udpPayload, rate, n, p.StepTime, index < udpFirstDown, index >= udpFirstDown}
}

func (spec udpSpec) echoes() int {
	if spec.rate != 0 {
		return 0
	}
	return (spec.n + udpEchoEvery - 1) / udpEchoEvery
}

type udpEvent struct {
	Seq                int
	SentNS, ReceivedNS int64
}

type udpTx struct {
	BufferErrors int `json:",omitempty"`
	SentNS       []int64
	DurationNS   int64
}

// Counters are per socket. Linux reports cumulative overflow through the last
// delivered datagram, not drops after that datagram or earlier in the stack.
type udpDrops struct {
	Observed *uint32 `json:",omitempty"`
	baseline uint32
}

func (d *udpDrops) init(enabled bool, initial uint32) {
	if enabled {
		d.baseline = initial
		d.Observed = new(uint32)
	}
}
func (d *udpDrops) sample(count uint32) {
	if d.Observed != nil {
		*d.Observed = count - d.baseline
	}
}

type udpServerData struct {
	Down  udpTx
	Up    []udpEvent
	Drops udpDrops
}

type udpTrial struct {
	spec           udpSpec
	id, challenge  [16]byte
	attempts       int
	peer           netip.AddrPort
	expires, start time.Time
	finished       bool
	load           bool
	echoed         []bool
	data           udpServerData
	overflow       bool
}

type udpState struct {
	mu    sync.Mutex
	next  int
	trial *udpTrial
}

func (s *server) registerUDP(ctx context.Context) {
	s.mux.HandleFunc("/udp/open", s.udpOpen)
	s.mux.HandleFunc("/udp/run", s.udpRun)
	s.mux.HandleFunc("/udp/result", s.udpResult)
	drops := udpEnableDrops(s.udp)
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
			if a == nil || a.ctx.Err() != nil {
				continue
			}
			if reply := a.udpReceive(b[:n], peer, now, drops, udpDropCount(oob[:m])); reply {
				// The only responses are a bounded, equal-size challenge and one
				// echo per selected validated sequence number, both to that exact peer.
				_, _ = s.udp.WriteToUDPAddrPort(b[:n], peer)
			}
		}
	}()
}

func (a *session) udpReceive(b []byte, peer netip.AddrPort, now time.Time, drops bool, count uint32) bool {
	u := a.udp
	u.mu.Lock()
	defer u.mu.Unlock()
	t := u.trial
	if t == nil || t.id != [16]byte(b[:16]) || now.After(t.expires) {
		return false
	}
	if n := len(b); n == udpHelloSize {
		if !t.start.IsZero() || t.attempts >= udpAttempts || peer.Addr().String() != a.ip || [16]byte(b[16:]) != [16]byte{} {
			return false
		}
		if t.attempts == 0 {
			t.peer = peer
			t.data.Drops.init(drops, count)
		}
		if peer != t.peer || !a.take(2*udpHelloSize) {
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
		if !a.take(int64(2 * len(b))) {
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
	if !a.take(int64(len(b))) {
		return false
	}
	t.data.Up = append(t.data.Up, event)
	t.data.Drops.sample(count)
	if t.echoed == nil || event.Seq%udpEchoEvery != 0 || t.echoed[event.Seq] || !a.take(int64(len(b))) {
		return false
	}
	t.echoed[event.Seq] = true
	b[16] = udpEcho
	return true
}

func udpDecode(b []byte, elapsed time.Duration) udpEvent {
	return udpEvent{int(binary.BigEndian.Uint32(b[17:])), int64(binary.BigEndian.Uint64(b[21:])), elapsed.Nanoseconds()}
}

// Recheck the session identity when acquiring current: a session can expire
// between the outer HTTPS middleware and the handler.
func (s *server) udpSession(w http.ResponseWriter, r *http.Request) *session {
	a := s.current()
	if a == nil || a.ctx.Err() != nil || r.Header.Get("Authorization") != "Bearer "+a.token {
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
	u := a.udp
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
		t.spec = udpStage(a.p, index)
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
	u := a.udp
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
	stop := context.AfterFunc(a.ctx, cancel)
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
			if !a.take(int64(len(b))) {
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
	u := a.udp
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
func udpSend(ctx context.Context, spec udpSpec, id [16]byte, kind byte, origin time.Time, write func([]byte) error) (udpTx, error) {
	tx := udpTx{SentNS: make([]int64, 0, spec.n)}
	b := make([]byte, spec.size)
	copy(b, id[:])
	b[16] = kind
	timer := time.NewTimer(0)
	defer timer.Stop()
	start := time.Now()
	var resume time.Time
	var backoff time.Duration
	for i := range spec.n + 1 {
		target := start.Add(spec.duration * time.Duration(i) / time.Duration(spec.n))
		// Suppress slots in the backoff interval rather than sending a burst
		// when the socket becomes writable. Only successful writes get IDs.
		if i < spec.n && target.Before(resume) {
			continue
		}
		if wait := time.Until(target); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				return tx, ctx.Err()
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return tx, ctx.Err()
		}
		if i == spec.n {
			break
		}
		if spec.rate != 0 && (time.Since(target) > 10*time.Millisecond || time.Since(start) >= spec.duration) {
			continue
		}
		rand.Read(b[udpHeader:])
		binary.BigEndian.PutUint32(b[17:], uint32(len(tx.SentNS)))
		ns := time.Since(origin).Nanoseconds()
		binary.BigEndian.PutUint64(b[21:], uint64(ns))
		if err := write(b); err != nil {
			if errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.EAGAIN) {
				tx.BufferErrors++
				backoff = min(10*time.Millisecond, max(time.Millisecond, backoff*2))
				resume = time.Now().Add(backoff)
				continue
			}
			return tx, err
		}
		backoff = 0
		tx.SentNS = append(tx.SentNS, ns)
	}
	tx.DurationNS = time.Since(start).Nanoseconds()
	return tx, nil
}

func (c *client) udpRequest(ctx context.Context, path, proof string) (io.ReadCloser, error) {
	req, err := c.request(ctx, "/udp/"+path)
	if err != nil {
		return nil, err
	}
	if proof != "" {
		req.Header.Set("X-UDP-Proof", proof)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, responseError(resp.StatusCode, fmt.Sprintf("UDP %s: %s", path, resp.Status))
	}
	return resp.Body, nil
}

func udpChallenge(conn *net.UDPConn, id [16]byte) (string, uint32, error) {
	var hello [udpHelloSize]byte
	copy(hello[:], id[:])
	var b [udpHelloSize + 1]byte
	var oob [64]byte
	for range udpAttempts {
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			return "", 0, err
		}
		if _, err := conn.Write(hello[:]); err != nil {
			return "", 0, err
		}
		n, m, _, _, err := conn.ReadMsgUDPAddrPort(b[:], oob[:])
		if err != nil {
			if e, ok := err.(net.Error); ok && e.Timeout() {
				continue
			}
			return "", 0, err
		}
		if n == udpHelloSize && [16]byte(b[:16]) == id && [16]byte(b[16:32]) != [16]byte{} {
			return hex.EncodeToString(b[16:32]), udpDropCount(oob[:m]), nil
		}
	}
	return "", 0, fmt.Errorf("no UDP challenge response after %d attempts", udpAttempts)
}

type udpSample struct {
	PayloadBytes, TargetMbps, PlannedPackets int
	Up, Down                                 udpTx
	UpReceipts, DownReceipts, EchoReceipts   []udpEvent `json:",omitempty"`
	ServerDrops, ClientDrops                 udpDrops
}

func (sample *udpSample) receive(conn *net.UDPConn, spec udpSpec, id [16]byte, origin time.Time) error {
	var b [udpPayload + 1]byte
	var oob [64]byte
	sample.DownReceipts = make([]udpEvent, 0, spec.n)
	for {
		n, m, _, _, err := conn.ReadMsgUDPAddrPort(b[:], oob[:])
		if err != nil {
			if e, ok := err.(net.Error); ok && e.Timeout() {
				return nil
			}
			return err
		}
		elapsed := time.Since(origin)
		if n != spec.size || [16]byte(b[:16]) != id {
			continue
		}
		event := udpDecode(b[:], elapsed)
		if event.Seq >= spec.n {
			return fmt.Errorf("out-of-range UDP sequence")
		}
		sample.ClientDrops.sample(udpDropCount(oob[:m]))
		switch b[16] {
		case udpDown:
			if len(sample.DownReceipts) >= 2*spec.n {
				return fmt.Errorf("excess downlink duplicates")
			}
			sample.DownReceipts = append(sample.DownReceipts, event)
		case udpEcho:
			if spec.rate != 0 || event.Seq%udpEchoEvery != 0 || len(sample.EchoReceipts) >= 2*spec.echoes() {
				return fmt.Errorf("invalid echo stream")
			}
			sample.EchoReceipts = append(sample.EchoReceipts, event)
		}
	}
}

func (c *client) udpBind(ctx context.Context, index int, conn *net.UDPConn, id *[16]byte, drops *udpDrops) (string, error) {
	enabled := drops != nil && udpEnableDrops(conn)
	body, err := c.udpRequest(ctx, "open?stage="+strconv.Itoa(index), "")
	if err != nil {
		return "", err
	}
	_, err = io.ReadFull(body, id[:])
	body.Close()
	if err != nil {
		return "", err
	}
	proof, baseline, err := udpChallenge(conn, *id)
	if err != nil {
		return "", err
	}
	if err = conn.SetDeadline(time.Time{}); err != nil {
		return "", err
	}
	if drops != nil {
		drops.init(enabled, baseline)
	}
	return proof, nil
}

func (c *client) udpMeasureStage(parent context.Context, index int, addr *net.UDPAddr) (udpSample, error) {
	spec := udpStage(c.p, index)
	sample := udpSample{PayloadBytes: spec.size, TargetMbps: spec.rate, PlannedPackets: spec.n}
	ctx, cancel := context.WithTimeout(parent, spec.duration+25*time.Second)
	defer cancel()
	conn, err := c.dialUDP(ctx, addr)
	if err != nil {
		return sample, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	var id [16]byte
	var counters *udpDrops
	if spec.down {
		_ = conn.SetReadBuffer(4 << 20)
		counters = &sample.ClientDrops
	}
	if spec.up {
		// Keep the kernel default if the OS rejects the requested size.
		_ = conn.SetWriteBuffer(256 << 10)
	}
	proof, err := c.udpBind(ctx, index, conn, &id, counters)
	if err != nil {
		return sample, err
	}
	origin := time.Now()
	var done chan error
	if spec.down {
		done = make(chan error, 1)
		go func() { done <- sample.receive(conn, spec, id, origin) }()
	}
	err = c.udpExchange(ctx, conn, spec, id, proof, origin, &sample.Up)
	grace := min(time.Second, spec.duration)
	if done != nil {
		if err == nil {
			err = conn.SetReadDeadline(time.Now().Add(grace))
		}
		if err != nil {
			conn.Close()
		}
		readErr := <-done
		if err == nil {
			err = readErr
		}
	} else if err == nil {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-time.After(grace):
		}
	}
	if err != nil {
		return sample, err
	}
	body, err := c.udpRequest(ctx, "result", proof)
	if err != nil {
		return sample, err
	}
	defer body.Close()
	var data udpServerData
	if err = json.NewDecoder(io.LimitReader(body, 16<<20)).Decode(&data); err != nil {
		return sample, err
	}
	sample.Down = data.Down
	sample.UpReceipts = data.Up
	if spec.up {
		sample.ServerDrops = data.Drops
	}
	return sample, nil
}

func (c *client) udpExchange(ctx context.Context, conn *net.UDPConn, spec udpSpec, id [16]byte, proof string, origin time.Time, tx *udpTx) error {
	body, err := c.udpRequest(ctx, "run", proof)
	if err != nil {
		return err
	}
	defer body.Close()
	if spec.up {
		*tx, err = udpSend(ctx, spec, id, udpUp, origin, func(b []byte) error { _, err := conn.Write(b); return err })
		if err != nil {
			return err
		}
	}
	marker, err := io.ReadAll(io.LimitReader(body, 3))
	if err != nil {
		return err
	}
	if string(marker) != "ok" {
		return errors.New("incomplete UDP server send")
	}
	return nil
}
