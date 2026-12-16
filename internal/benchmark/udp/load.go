package udp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

const (
	loadTick = 100 * time.Millisecond
	// Setup and slow drains between transfer windows may span the session.
	loadCount = int(protocol.SessionTTL / loadTick)
)

// Emitting callbacks in send order makes a loss indistinguishable from a
// slow reply until its deadline. The timestamp always denotes the send.
func LoadEcho(ctx context.Context, c *benchmark.Client, record func(time.Time, time.Duration)) (err error) {
	trace := newTrace(c, loadStage)
	trace.FailureAt = "setup"
	defer func() { finishTrace(trace, err) }()
	addr, err := net.ResolveUDPAddr("udp4", c.Addr)
	if err != nil {
		return err
	}
	conn, err := c.DialUDP(ctx, addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	var id [16]byte
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	ch := channel{conn: conn}
	proof, err := ch.bind(ctx, c, trace, &id, nil)
	origin := time.Now()
	if err == nil {
		trace.FailureAt = "transfer"
		err = exchange(ctx, c, conn, stageSpec{}, id, proof, origin, nil)
	}
	stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	type probe struct {
		sent time.Time
		rtt  time.Duration
	}
	// Only outstanding probes need storage. Allow one late tick followed
	// immediately by the next scheduled send.
	var probes [protocol.UDPEchoTimeout/loadTick + 2]probe
	var b [65]byte
	next := time.Now()
	first, sentCount := 0, 0
	for {
		now := time.Now()
		for first < sentCount {
			p := probes[first%len(probes)]
			if p.rtt == 0 && now.Sub(p.sent) < protocol.UDPEchoTimeout {
				break
			}
			record(p.sent, p.rtt)
			first++
		}
		if ctx.Err() == nil && !now.Before(next) {
			if sentCount == loadCount {
				return errors.New("load UDP probe limit reached")
			}
			copy(b[:], id[:])
			b[16] = uploadPacket
			binary.BigEndian.PutUint32(b[17:], uint32(sentCount))
			rand.Read(b[headerSize:64])
			sent := time.Now()
			binary.BigEndian.PutUint64(b[21:], uint64(sent.Sub(origin)))
			if err := conn.SetWriteDeadline(sent.Add(loadTick)); err != nil {
				return err
			}
			if _, err := conn.Write(b[:64]); err != nil {
				return err
			}
			probes[sentCount%len(probes)] = probe{sent: sent}
			sentCount++
			next = next.Add(loadTick)
			if !next.After(sent) {
				next = sent.Add(loadTick)
			}
		}
		deadline := next
		if ctx.Err() != nil {
			if first == sentCount {
				return nil
			}
			deadline = probes[first%len(probes)].sent.Add(protocol.UDPEchoTimeout)
		}
		if err := conn.SetReadDeadline(deadline); err != nil {
			return err
		}
		n, err := conn.Read(b[:])
		if err != nil {
			if e, ok := err.(net.Error); ok && e.Timeout() {
				continue
			}
			return err
		}
		received := time.Now()
		if n != 64 || [16]byte(b[:16]) != id || b[16] != echoPacket {
			continue
		}
		e := decode(b[:], received.Sub(origin))
		if e.Seq < first || e.Seq >= sentCount {
			continue
		}
		p := &probes[e.Seq%len(probes)]
		rtt := received.Sub(p.sent)
		if p.rtt == 0 && rtt <= protocol.UDPEchoTimeout && e.SentNS == p.sent.Sub(origin).Nanoseconds() {
			p.rtt = rtt
		}
	}
}
