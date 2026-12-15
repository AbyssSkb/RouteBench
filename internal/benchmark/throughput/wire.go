package throughput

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
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

// One authenticated HTTP/1.1 upgrade per stream. GO/ACK is a barrier, not a
// clock synchronization protocol. Download bins use the client GO clock,
// upload bins the server barrier clock. The latter lies between GO and ACK.
var bulkStages = [...]struct {
	name, label string
	down, up    int
}{
	{"download.single", "Single-stream download", 1, 0},
	{"upload.single", "Single-stream upload", 0, 1},
	{"download.parallel", "Four-stream download", 4, 0},
	{"upload.parallel", "Four-stream upload", 0, 4},
	{"full_duplex", "Full duplex", 1, 1},
}

const (
	bulkSetup   = 10 * time.Second
	drainIdle   = 10 * time.Second
	drainLimit  = 30 * time.Second
	bulkBlock   = (64 << 10) - 1 // frame including tag fills four full TLS records
	bulkUpgrade = "routebench-bulk/2"
)

func OpenStream(ctx context.Context, c *benchmark.Client, stage, slot int) (*tls.Conn, error) {
	req, err := c.Request(ctx, fmt.Sprintf("/bulk/%d/%d", stage, slot))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", bulkUpgrade)
	cfg := c.TLS.Clone()
	cfg.NextProtos = []string{"http/1.1"}
	setup, cancel := context.WithTimeout(ctx, bulkSetup)
	defer cancel()
	d := tls.Dialer{Config: cfg, NetDialer: c.Dialer}
	raw, err := d.DialContext(setup, "tcp4", c.Addr)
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
		return nil, protocol.ResponseError(res.StatusCode, fmt.Sprintf("bulk upgrade rejected: HTTP %d", res.StatusCode))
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
	Bytes         int64                 `json:"bytes"`
	TCP           *platform.TCPCounters `json:"tcp,omitempty"`
	CounterSpanNS int64                 `json:"counter_span_ns,omitempty"`
}
type bulkRx struct {
	Bytes   int64   `json:"bytes"`
	Bins    []int64 `json:"bins"`
	FirstNS int64   `json:"first_ns"`
	EndNS   int64   `json:"end_ns"`
}

func bulkSend(conn net.Conn, r io.Reader, end time.Time, take func(int64) bool) (bulkTx, error) {
	var tx bulkTx
	block := make([]byte, 1+bulkBlock)
	started := time.Now()
	before := platform.TCPInfo(conn)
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
	tx.TCP = platform.TCPDelta(before, platform.TCPInfo(conn))
	if tx.TCP != nil {
		tx.CounterSpanNS = time.Since(started).Nanoseconds()
	}
	return tx, nil
}

func bulkReceive(conn net.Conn, r io.Reader, epoch time.Time, p protocol.Plan, take func(int64) bool) (bulkRx, error) {
	rx := bulkRx{Bins: make([]int64, p.Window/p.Bin)}
	// Only the receiver can observe queued payload arriving after the window.
	// Renew its read deadline on progress, never the measurement window itself.
	windowEnd := p.Warmup + p.Window
	drainCapped := false
	if err := conn.SetReadDeadline(epoch.Add(windowEnd + drainIdle)); err != nil {
		return rx, err
	}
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
			if elapsed >= windowEnd && !drainCapped {
				deadline := min(elapsed+drainIdle, windowEnd+drainLimit)
				if err := conn.SetReadDeadline(epoch.Add(deadline)); err != nil {
					return rx, err
				}
				drainCapped = deadline == windowEnd+drainLimit
			}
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
	AckNS        int64  `json:"ack_ns"`
	Tx           bulkTx `json:"sender"`
	Rx           bulkRx `json:"receiver"`
	Verified     bool   `json:"verified"`
	FailurePhase string `json:"failure_phase,omitempty"`
	Failure      string `json:"failure,omitempty"`
	Timeout      bool   `json:"timeout,omitempty"`
}

func (s *bulkStream) fail(phase string, err error) error {
	s.FailurePhase = phase
	s.Failure = err.Error()
	var netErr net.Error
	s.Timeout = errors.As(err, &netErr) && netErr.Timeout()
	return fmt.Errorf("%s: %w", phase, err)
}

func (s *bulkStream) run(conn net.Conn, epoch time.Time, p protocol.Plan, down bool) (err error) {
	phase := "barrier"
	defer func() {
		if err == nil {
			s.Verified = true
			return
		}
		if phase == "transfer" {
			elapsed := time.Since(epoch)
			switch {
			case elapsed < p.Warmup:
				phase = "warmup"
			case elapsed < p.Warmup+p.Window:
				phase = "measurement"
			default:
				phase = "drain"
			}
		}
		err = s.fail(phase, err)
	}()
	if err := conn.SetDeadline(epoch.Add(p.Warmup + p.Window + drainLimit)); err != nil {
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
	phase = "transfer"
	if down {
		s.Rx, err = bulkReceive(conn, conn, epoch, p, nil)
		if err == nil {
			phase = "summary"
			err = dec.Decode(&s.Tx)
		}
	} else {
		// ACK is at or after the server epoch. Sending through ACK+duration
		// guarantees coverage of the complete receiver window without clock sync.
		s.Tx, err = bulkSend(conn, conn, ack.Add(p.Warmup+p.Window), nil)
		if err == nil {
			phase = "summary"
			err = dec.Decode(&s.Rx)
		}
	}
	if err != nil {
		return err
	}
	phase = "validation"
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
