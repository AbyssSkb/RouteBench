package udp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net/netip"
	"syscall"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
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

func udpStage(p protocol.Plan, index int) udpSpec {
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
	Seq        int   `json:"seq"`
	SentNS     int64 `json:"sent_ns"`
	ReceivedNS int64 `json:"received_ns"`
}

type udpTx struct {
	BufferErrors int     `json:"buffer_errors,omitempty"`
	SentNS       []int64 `json:"sent_ns"`
	DurationNS   int64   `json:"duration_ns"`
}

// Counters are per socket. Linux reports cumulative overflow through the last
// delivered datagram, not drops after that datagram or earlier in the stack.
type udpDrops struct {
	Observed *uint32 `json:"observed,omitempty"`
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
	Buffers        *udpBuffers `json:"buffers,omitempty"`
	Download       udpTx       `json:"download"`
	UploadReceipts []udpEvent  `json:"upload_receipts"`
	Drops          udpDrops    `json:"drops"`
}

type udpTrial struct {
	spec           udpSpec
	id, challenge  [16]byte
	attempts       int
	peer           netip.AddrPort
	expires, start time.Time
	cancel         context.CancelFunc
	done           chan struct{}
	finished       bool
	load           bool
	echoed         []bool
	data           udpServerData
	overflow       bool
}

func udpDecode(b []byte, elapsed time.Duration) udpEvent {
	return udpEvent{int(binary.BigEndian.Uint32(b[17:])), int64(binary.BigEndian.Uint64(b[21:])), elapsed.Nanoseconds()}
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
