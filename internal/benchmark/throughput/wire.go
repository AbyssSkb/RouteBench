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
var stages = [...]struct {
	name, label string
	down, up    int
}{
	{"download.single", "Single-stream download", 1, 0},
	{"upload.single", "Single-stream upload", 0, 1},
	{"download.parallel", "4-stream download", 4, 0},
	{"upload.parallel", "4-stream upload", 0, 4},
	{"full_duplex", "Full duplex", 1, 1},
}

const (
	setupTimeout    = 10 * time.Second
	drainIdle       = 10 * time.Second
	drainLimit      = 30 * time.Second
	blockSize       = (64 << 10) - 1 // frame including tag fills four full TLS records
	upgradeProtocol = "routebench-bulk/3"
)

var (
	errFrame       = errors.New("invalid throughput frame")
	errReservation = errors.New("payload reservation failed")
	errEarlyEnd    = errors.New("throughput stream ended early")
)

func OpenStream(ctx context.Context, c *benchmark.Client, stage, slot int) (*tls.Conn, error) {
	req, err := c.Request(ctx, fmt.Sprintf("/bulk/%d/%d", stage, slot))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", upgradeProtocol)
	cfg := c.TLS.Clone()
	cfg.NextProtos = []string{"http/1.1"}
	setup, cancel := context.WithTimeout(ctx, setupTimeout)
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
		return nil, errors.New("throughput requires HTTP/1.1 ALPN")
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
	if res.StatusCode != http.StatusSwitchingProtocols || res.Header.Get("Upgrade") != upgradeProtocol || res.Header.Get("Connection") != "Upgrade" {
		conn.Close()
		return nil, protocol.ResponseError(res.StatusCode, fmt.Sprintf("throughput upgrade rejected: HTTP %d", res.StatusCode))
	}
	return conn, nil
}

func expectFrame(r io.Reader, want byte) error {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return err
	}
	if b[0] != want {
		return errFrame
	}
	return nil
}

// TLS provides incompressibility on the wire. A one-byte frame header lets
// the server charge a complete fixed block *before* processing its payload.
// The final marker and its acknowledgement cover all data including drain.
type senderStats struct {
	Bytes         int64                 `json:"bytes"`
	TCP           *platform.TCPCounters `json:"tcp,omitempty"`
	CounterSpanNS int64                 `json:"counter_span_ns,omitempty"`
}
type receiverStats struct {
	Bytes   int64   `json:"bytes"`
	Bins    []int64 `json:"bins"`
	FirstNS int64   `json:"first_ns"`
	EndNS   int64   `json:"end_ns"`
}

func send(conn net.Conn, r io.Reader, end time.Time, take func(int64) bool) (senderStats, error) {
	var tx senderStats
	block := make([]byte, 1+blockSize)
	started := time.Now()
	before := platform.TCPInfo(conn)
	for time.Now().Before(end) {
		if take != nil && !take(blockSize) {
			return tx, errReservation
		}
		n, err := conn.Write(block)
		tx.Bytes += int64(max(0, n-1)) // exclude the frame tag, even on a partial write
		if err != nil {
			return tx, err
		}
		if n != len(block) {
			return tx, io.ErrShortWrite
		}
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		return tx, err
	}
	// A final block can reach the receiver just before its hard drain cap.
	// Leave room for the acknowledgement without extending payload writes.
	if err := conn.SetReadDeadline(end.Add(drainLimit + setupTimeout)); err != nil {
		return tx, err
	}
	if err := expectFrame(r, 'D'); err != nil {
		return tx, err
	}
	tx.TCP = platform.TCPDelta(before, platform.TCPInfo(conn))
	if tx.TCP != nil {
		tx.CounterSpanNS = time.Since(started).Nanoseconds()
	}
	return tx, nil
}

func receive(conn net.Conn, r io.Reader, epoch time.Time, p protocol.Plan, take func(int64) bool) (receiverStats, error) {
	rx := receiverStats{Bins: make([]int64, p.Window/p.Bin)}
	// Only the receiver can observe queued payload arriving after the window.
	// Renew its read deadline on progress, never the measurement window itself.
	windowEnd := p.Warmup + p.Window
	drainCapped := false
	if err := conn.SetReadDeadline(epoch.Add(windowEnd + drainIdle)); err != nil {
		return rx, err
	}
	buf := make([]byte, blockSize)
	var head [1]byte
	for {
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return rx, err
		}
		if head[0] == 1 {
			break
		}
		if head[0] != 0 {
			return rx, errFrame
		}
		if take != nil && !take(blockSize) {
			return rx, errReservation
		}
		for remaining := blockSize; remaining > 0; {
			n, err := r.Read(buf[:remaining])
			elapsed := time.Since(epoch)
			if n > 0 && rx.Bytes == 0 {
				rx.FirstNS = int64(elapsed)
			}
			if t := elapsed - p.Warmup; t >= 0 && t < p.Window {
				rx.Bins[t/p.Bin] += int64(n)
			}
			remaining -= n
			rx.Bytes += int64(n)
			// A reader may deliver the final bytes and an error together.
			if err != nil {
				return rx, err
			}
			if n > 0 && elapsed >= windowEnd && !drainCapped {
				deadline := min(elapsed+drainIdle, windowEnd+drainLimit)
				if err := conn.SetReadDeadline(epoch.Add(deadline)); err != nil {
					return rx, err
				}
				drainCapped = deadline == windowEnd+drainLimit
			}
		}
	}
	rx.EndNS = int64(time.Since(epoch))
	if time.Duration(rx.EndNS) < windowEnd {
		return rx, errEarlyEnd
	}
	if err := conn.SetWriteDeadline(time.Now().Add(setupTimeout)); err != nil {
		return rx, err
	}
	_, err := conn.Write([]byte{'D'})
	return rx, err
}

type stream struct {
	AckNS         int64          `json:"ack_ns"`
	Tx            senderStats    `json:"sender"`
	Rx            receiverStats  `json:"receiver"`
	Verified      bool           `json:"verified"`
	FailurePhase  string         `json:"failure_phase,omitempty"`
	Failure       string         `json:"failure,omitempty"`
	Timeout       bool           `json:"timeout,omitempty"`
	ServerFailure *serverFailure `json:"server_failure,omitempty"`
}

func (s *stream) fail(phase string, err error) error {
	s.FailurePhase = phase
	s.Failure = err.Error()
	var netErr net.Error
	s.Timeout = errors.As(err, &netErr) && netErr.Timeout()
	return fmt.Errorf("%s: %w", phase, err)
}

func transferPhase(epoch time.Time, p protocol.Plan) string {
	elapsed := time.Since(epoch)
	switch {
	case elapsed < p.Warmup:
		return "warmup"
	case elapsed < p.Warmup+p.Window:
		return "measurement"
	default:
		return "drain"
	}
}

func (s *stream) run(conn net.Conn, epoch time.Time, p protocol.Plan, down bool) (err error) {
	phase := "barrier"
	defer func() {
		if err == nil {
			s.Verified = true
			return
		}
		if phase == "transfer" {
			phase = transferPhase(epoch, p)
		}
		err = s.fail(phase, err)
	}()
	if err := conn.SetDeadline(epoch.Add(p.Warmup)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte{'G'}); err != nil {
		return err
	}
	if err := expectFrame(conn, 'A'); err != nil {
		return err
	}
	ack := time.Now()
	s.AckNS = int64(ack.Sub(epoch))
	if time.Duration(s.AckNS) >= p.Warmup {
		return errors.New("throughput barrier missed warmup")
	}
	// The upload sender's end and write deadline use the same clock. ACK
	// follows the server epoch, so this covers the receiver's whole window.
	end := ack.Add(p.Warmup + p.Window)
	if err := conn.SetDeadline(end.Add(drainLimit)); err != nil {
		return err
	}
	phase = "transfer"
	var summary any
	if down {
		s.Rx, err = receive(conn, conn, epoch, p, nil)
		summary = &s.Tx
	} else {
		s.Tx, err = send(conn, conn, end, nil)
		summary = &s.Rx
	}
	if err != nil {
		return err
	}
	// The payload drain deadline is not a deadline for the JSON summary.
	phase = "summary"
	if err := conn.SetReadDeadline(time.Now().Add(setupTimeout)); err != nil {
		return err
	}
	if err := json.NewDecoder(io.LimitReader(conn, 64<<10)).Decode(summary); err != nil {
		return err
	}
	phase = "validation"
	if s.Tx.Bytes <= 0 || s.Tx.Bytes != s.Rx.Bytes || len(s.Rx.Bins) != int(p.Window/p.Bin) {
		return errors.New("throughput payload accounting mismatch")
	}
	// For upload, the server epoch can lag the client by at most the ACK
	// delay. Even at that bound every stream must be active before load probes.
	firstLimit := p.Warmup
	if !down {
		firstLimit -= time.Duration(s.AckNS)
	}
	if s.Rx.FirstNS < 0 || time.Duration(s.Rx.FirstNS) >= firstLimit || time.Duration(s.Rx.EndNS) < p.Warmup+p.Window {
		return errors.New("throughput stream did not cover measurement window")
	}
	left := s.Rx.Bytes
	for _, n := range s.Rx.Bins {
		if n < 0 || n > left {
			return errors.New("invalid throughput bin accounting")
		}
		left -= n
	}
	if left == s.Rx.Bytes {
		return errors.New("no throughput payload in measurement window")
	}
	return nil
}
