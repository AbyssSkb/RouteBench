package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// One authenticated HTTP/1.1 upgrade per stream. GO/ACK is a barrier, not a
// clock synchronization protocol. Download bins use the client GO clock,
// upload bins the server barrier clock. The latter lies between GO and ACK.
var bulkStages = [...]struct {
	name     string
	down, up int
}{
	{"down1", 1, 0}, {"up1", 0, 1}, {"down4", 4, 0}, {"up4", 0, 4}, {"duplex", 1, 1},
}

const (
	bulkSetup   = 10 * time.Second
	bulkDrain   = 10 * time.Second
	bulkBlock   = (64 << 10) - 1 // frame including tag fills four full TLS records
	bulkUpgrade = "routebench-bulk/1"
)

type bulkState struct {
	active                          int
	drained                         chan struct{}
	mu                              sync.Mutex
	stage, slots, arrived, finished int
	ready                           chan struct{}
	epoch                           time.Time
}

// A session admits each slot exactly once, in stage order. No replacements
// after a failed upgrade, timeout or reset.
func (b *bulkState) claim(stage, slot int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if stage < 0 || stage >= len(bulkStages) || stage != b.stage {
		return false
	}
	spec := bulkStages[stage]
	if slot < 0 || slot >= spec.down+spec.up || b.slots&(1<<slot) != 0 {
		return false
	}
	if b.slots == 0 {
		b.ready = make(chan struct{})
	}
	b.slots |= 1 << slot
	if b.active == 0 {
		b.drained = make(chan struct{})
	}
	b.active++
	return true
}

func (b *bulkState) barrier(ctx context.Context, n int) (time.Time, error) {
	b.mu.Lock()
	b.arrived++
	ready := b.ready
	if b.arrived == n {
		b.epoch = time.Now()
		close(ready)
	}
	b.mu.Unlock()
	select {
	case <-ready:
		return b.epoch, nil
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
}

func (b *bulkState) finish(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.finished++
	if b.finished == n {
		b.stage++
		b.slots = 0
		b.arrived = 0
		b.finished = 0
	}
}

func (b *bulkState) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.active--
	if b.active == 0 {
		close(b.drained)
	}
}

// A failed stream consumes its slot. Advance only after its handlers have
// stopped; never allow a second attempt at an already charged stage.
func (b *bulkState) abandon(ctx context.Context, stage int) bool {
	for {
		b.mu.Lock()
		if stage < 0 || stage >= len(bulkStages) || stage != b.stage {
			done := stage >= 0 && stage+1 == b.stage
			b.mu.Unlock()
			return done
		}
		if b.active == 0 {
			b.stage++
			b.slots, b.arrived, b.finished = 0, 0, 0
			b.mu.Unlock()
			return true
		}
		drained := b.drained
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-drained:
		}
	}
}

func (s *server) registerBulk() {
	s.mux.HandleFunc("POST /bulk/abandon/{stage}", func(w http.ResponseWriter, r *http.Request) {
		a := s.current()
		stage, err := strconv.Atoi(r.PathValue("stage"))
		if a == nil || err != nil || !a.bulk.abandon(r.Context(), stage) {
			http.Error(w, "cannot advance stage", http.StatusConflict)
			return
		}
		json.NewEncoder(w).Encode(true)
	})
	s.mux.HandleFunc("GET /bulk/{stage}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		sess := s.current()
		if sess == nil || r.Header.Get("Authorization") != "Bearer "+sess.token {
			http.Error(w, "inactive session", http.StatusForbidden)
			return
		}
		stage, e1 := strconv.Atoi(r.PathValue("stage"))
		slot, e2 := strconv.Atoi(r.PathValue("slot"))
		if e1 != nil || e2 != nil || r.Method != "GET" || r.TLS == nil || r.ProtoMajor != 1 || r.ProtoMinor != 1 || r.ContentLength != 0 || r.Header.Get("Connection") != "Upgrade" || r.Header.Get("Upgrade") != bulkUpgrade {
			http.Error(w, "invalid bulk request", http.StatusBadRequest)
			return
		}
		if !sess.bulk.claim(stage, slot) {
			http.Error(w, "unexpected bulk stream", http.StatusConflict)
			return
		}
		defer sess.bulk.release()
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			http.Error(w, "upgrade failed", http.StatusInternalServerError)
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(sess.ctx, func() { conn.SetDeadline(time.Now()) })
		defer stop()
		setup, cancel := context.WithTimeout(sess.ctx, bulkSetup)
		defer cancel()
		deadline, _ := setup.Deadline()
		if conn.SetDeadline(deadline) != nil || setup.Err() != nil {
			return
		}
		if _, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+bulkUpgrade+"\r\n\r\n"); err != nil {
			return
		}
		if err = bulkExpect(rw.Reader, 'G'); err != nil {
			return
		}
		spec := bulkStages[stage]
		n := spec.down + spec.up
		epoch, err := sess.bulk.barrier(setup, n)
		if err != nil {
			return
		}
		p := sess.p
		if conn.SetDeadline(epoch.Add(p.Warmup+p.Window+bulkDrain)) != nil || sess.ctx.Err() != nil {
			return
		}
		if _, err = conn.Write([]byte{'A'}); err != nil {
			return
		}
		var summary any
		if slot < spec.down {
			summary, err = bulkSend(conn, rw.Reader, epoch.Add(p.Warmup+p.Window), sess.take)
		} else {
			summary, err = bulkReceive(conn, rw.Reader, epoch, p, sess.take)
		}
		if err != nil {
			return
		}
		// Publish completion before the client can observe the final summary.
		sess.bulk.finish(n)
		json.NewEncoder(conn).Encode(summary)
	})
}

func (c *client) openBulk(ctx context.Context, stage, slot int) (*tls.Conn, error) {
	req, err := c.request(ctx, fmt.Sprintf("/bulk/%d/%d", stage, slot))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", bulkUpgrade)
	cfg := c.tls.Clone()
	cfg.NextProtos = []string{"http/1.1"}
	setup, cancel := context.WithTimeout(ctx, bulkSetup)
	defer cancel()
	d := tls.Dialer{Config: cfg, NetDialer: c.dialer}
	raw, err := d.DialContext(setup, "tcp4", c.addr)
	if err != nil {
		return nil, err
	}
	conn := raw.(*tls.Conn)
	stop := context.AfterFunc(setup, func() { conn.NetConn().Close() })
	defer stop()
	if conn.ConnectionState().NegotiatedProtocol != "http/1.1" {
		conn.Close()
		return nil, errors.New("bulk requires HTTP/1.1 ALPN")
	}
	if err = req.Write(conn); err != nil {
		conn.Close()
		return nil, err
	}
	// No server data follows the response until the client sends GO.
	res, err := http.ReadResponse(bufio.NewReader(io.LimitReader(conn, 8192)), req)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if res.StatusCode != http.StatusSwitchingProtocols || res.Header.Get("Upgrade") != bulkUpgrade || res.Header.Get("Connection") != "Upgrade" {
		conn.Close()
		return nil, responseError(res.StatusCode, fmt.Sprintf("bulk upgrade rejected: HTTP %d", res.StatusCode))
	}
	return conn, nil
}

func bulkExpect(r io.Reader, want byte) error {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return err
	}
	if b[0] != want {
		return errors.New("unexpected bulk frame")
	}
	return nil
}

// TLS provides incompressibility on the wire. A one-byte frame header lets
// the server charge a complete fixed block *before* processing its payload.
// The final marker and its acknowledgement cover all data including drain.
type bulkTx struct {
	Bytes int64
	TCP   *bulkCounters `json:",omitempty"`
}
type bulkRx struct {
	Bytes          int64
	Bins           []int64
	FirstNS, EndNS int64
}

func bulkSend(conn net.Conn, r io.Reader, end time.Time, take func(int64) bool) (bulkTx, error) {
	var tx bulkTx
	block := make([]byte, 1+bulkBlock)
	before := bulkTCP(conn)
	for time.Now().Before(end) {
		if take != nil && !take(bulkBlock) {
			return tx, errors.New("bulk budget exceeded")
		}
		if _, err := conn.Write(block); err != nil {
			return tx, err
		}
		tx.Bytes += bulkBlock
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		return tx, err
	}
	if err := bulkExpect(r, 'D'); err != nil {
		return tx, err
	}
	tx.TCP = bulkDelta(before, bulkTCP(conn))
	return tx, nil
}

func bulkReceive(conn net.Conn, r io.Reader, epoch time.Time, p plan, take func(int64) bool) (bulkRx, error) {
	rx := bulkRx{Bins: make([]int64, p.Window/p.Bin)}
	buf := make([]byte, bulkBlock)
	var head [1]byte
	for {
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return rx, err
		}
		if head[0] == 1 {
			break
		}
		if head[0] != 0 {
			return rx, errors.New("invalid bulk payload frame")
		}
		if take != nil && !take(bulkBlock) {
			return rx, errors.New("bulk budget exceeded")
		}
		for remaining := bulkBlock; remaining > 0; {
			n, err := r.Read(buf[:remaining])
			if err != nil {
				return rx, err
			}
			elapsed := time.Since(epoch)
			if rx.Bytes == 0 {
				rx.FirstNS = int64(elapsed)
			}
			if t := elapsed - p.Warmup; t >= 0 && t < p.Window {
				rx.Bins[t/p.Bin] += int64(n)
			}
			remaining -= n
			rx.Bytes += int64(n)
		}
	}
	rx.EndNS = int64(time.Since(epoch))
	if time.Duration(rx.EndNS) < p.Warmup+p.Window {
		return rx, errors.New("bulk stream ended early")
	}
	_, err := conn.Write([]byte{'D'})
	return rx, err
}

type bulkStream struct {
	AckNS int64
	Tx    bulkTx
	Rx    bulkRx
}

func (s *bulkStream) run(conn net.Conn, epoch time.Time, p plan, down bool) error {
	if err := conn.SetDeadline(epoch.Add(p.Warmup + p.Window + bulkDrain)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte{'G'}); err != nil {
		return err
	}
	if err := bulkExpect(conn, 'A'); err != nil {
		return err
	}
	ack := time.Now()
	s.AckNS = int64(ack.Sub(epoch))
	if time.Duration(s.AckNS) >= p.Warmup {
		return errors.New("bulk barrier missed warmup")
	}
	dec := json.NewDecoder(io.LimitReader(conn, 64<<10))
	var err error
	if down {
		s.Rx, err = bulkReceive(conn, conn, epoch, p, nil)
		if err == nil {
			err = dec.Decode(&s.Tx)
		}
	} else {
		// ACK is at or after the server epoch. Sending through ACK+duration
		// guarantees coverage of the complete receiver window without clock sync.
		s.Tx, err = bulkSend(conn, conn, ack.Add(p.Warmup+p.Window), nil)
		if err == nil {
			err = dec.Decode(&s.Rx)
		}
	}
	if err != nil {
		return err
	}
	if s.Tx.Bytes <= 0 || s.Tx.Bytes != s.Rx.Bytes || len(s.Rx.Bins) != int(p.Window/p.Bin) {
		return errors.New("bulk payload accounting mismatch")
	}
	// For upload, the server epoch can lag the client by at most the ACK
	// delay. Even at that bound every stream must be active before load probes.
	firstLimit := p.Warmup
	if !down {
		firstLimit -= time.Duration(s.AckNS)
	}
	if s.Rx.FirstNS < 0 || time.Duration(s.Rx.FirstNS) >= firstLimit || time.Duration(s.Rx.EndNS) < p.Warmup+p.Window {
		return errors.New("bulk stream did not cover measurement window")
	}
	left := s.Rx.Bytes
	for _, n := range s.Rx.Bins {
		if n < 0 || n > left {
			return errors.New("invalid bulk bin accounting")
		}
		left -= n
	}
	if left == s.Rx.Bytes {
		return errors.New("no bulk payload in measurement window")
	}
	return nil
}
