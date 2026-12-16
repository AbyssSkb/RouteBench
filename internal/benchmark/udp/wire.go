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

var payloadSizes = [...]int{64, 512, 1200}

const (
	loadStage         = len(payloadSizes)
	firstUpload       = loadStage + 1
	firstDownload     = firstUpload + len(protocol.UDPStepMbps)
	stageCount        = firstDownload + len(protocol.UDPStepMbps)
	payloadSize       = 1200
	echoEvery         = 5
	helloSize         = 32
	challengeAttempts = 3
	// Data header: per-stage ID, direction, zero-based sequence, monotonic offset.
	headerSize          = 16 + 1 + 4 + 8
	uploadPacket   byte = 1
	downloadPacket byte = 2
	echoPacket     byte = 3
)

type stageSpec struct {
	size, rate, n int
	duration      time.Duration
	up, down      bool
}

func stageAt(p protocol.Plan, index int) stageSpec {
	if index < loadStage {
		return stageSpec{payloadSizes[index], 0, p.UDPPackets, p.UDPTick * time.Duration(p.UDPPackets), true, true}
	}
	if index == loadStage {
		return stageSpec{size: 64, n: loadCount, duration: protocol.SessionTTL, up: true}
	}
	rate := protocol.UDPStepMbps[(index-firstUpload)%len(protocol.UDPStepMbps)]
	const bits = payloadSize * 8
	n := max(1, int((int64(rate)*p.StepTime.Nanoseconds()+bits*500)/(bits*1000)))
	return stageSpec{payloadSize, rate, n, p.StepTime, index < firstDownload, index >= firstDownload}
}

func (spec stageSpec) direction() string {
	if spec.up && spec.down {
		return "both"
	}
	if spec.down {
		return "download"
	}
	return "upload"
}

func (spec stageSpec) echoes() int {
	if spec.rate != 0 {
		return 0
	}
	return (spec.n + echoEvery - 1) / echoEvery
}

type packetEvent struct {
	Seq        int   `json:"seq"`
	SentNS     int64 `json:"sent_ns"`
	ReceivedNS int64 `json:"received_ns"`
}

type transmission struct {
	BufferErrors int     `json:"buffer_errors,omitempty"`
	SentNS       []int64 `json:"sent_ns"`
	DurationNS   int64   `json:"duration_ns"`
}

// Counters are per socket. Linux reports cumulative overflow through the last
// delivered datagram, not drops after that datagram or earlier in the stack.
type socketDrops struct {
	Observed *uint32 `json:"observed,omitempty"`
	baseline uint32
}

func (d *socketDrops) init(enabled bool, initial uint32) {
	if enabled {
		d.baseline = initial
		d.Observed = new(uint32)
	}
}
func (d *socketDrops) sample(count uint32) {
	if d.Observed != nil {
		*d.Observed = count - d.baseline
	}
}

type serverData struct {
	Buffers        *socketBuffers `json:"buffers,omitempty"`
	Download       transmission   `json:"download"`
	UploadReceipts []packetEvent  `json:"upload_receipts"`
	Drops          socketDrops    `json:"drops"`
}

type trial struct {
	index          int
	reused         bool
	spec           stageSpec
	id, challenge  [16]byte
	attempts       int
	peer           netip.AddrPort
	expires, start time.Time
	cancel         context.CancelFunc
	done           chan struct{}
	finished       bool
	load           bool
	echoed         []bool
	data           serverData
	overflow       bool
}

func decode(b []byte, elapsed time.Duration) packetEvent {
	return packetEvent{int(binary.BigEndian.Uint32(b[17:])), int64(binary.BigEndian.Uint64(b[21:])), elapsed.Nanoseconds()}
}

// Schedule against an absolute monotonic timeline. A delayed wakeup can batch
// packets, but a long stall must not cause an unlimited catch-up burst. A
// skipped load slot never acquires a sequence number and is not network loss.
func send(ctx context.Context, spec stageSpec, id [16]byte, kind byte, origin time.Time, write func([]byte) error) (transmission, error) {
	tx := transmission{SentNS: make([]int64, 0, spec.n)}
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
		rand.Read(b[headerSize:])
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
