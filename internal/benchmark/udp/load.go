package udp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
)

const (
	udpLoadTick    = 100 * time.Millisecond
	udpLoadCount   = 3000
	udpLoadTimeout = 2 * time.Second
)

// Emitting callbacks in send order makes a loss indistinguishable from a
// slow reply until its deadline. The timestamp always denotes the send.
func LoadEcho(ctx context.Context, c *benchmark.Client, sample func(time.Time, time.Duration)) error {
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
	proof, err := bind(ctx, c, udpStages, conn, &id, nil)
	origin := time.Now()
	if err == nil {
		err = exchange(ctx, c, conn, udpSpec{}, id, proof, origin, nil)
	}
	stop()
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	type probe struct {
		sent time.Time
		rtt  time.Duration
	}
	probes := make([]probe, 0, udpLoadCount)
	var b [65]byte
	next := time.Now()
	first := 0
	for {
		now := time.Now()
		for first < len(probes) {
			p := probes[first]
			if p.rtt == 0 && now.Sub(p.sent) < udpLoadTimeout {
				break
			}
			sample(p.sent, p.rtt)
			first++
		}
		if ctx.Err() != nil && first == len(probes) {
			return nil
		}
		if ctx.Err() == nil && !now.Before(next) {
			if len(probes) == udpLoadCount {
				return errors.New("load UDP probe limit reached")
			}
			copy(b[:], id[:])
			b[16] = udpUp
			binary.BigEndian.PutUint32(b[17:], uint32(len(probes)))
			rand.Read(b[udpHeader:64])
			sent := time.Now()
			binary.BigEndian.PutUint64(b[21:], uint64(sent.Sub(origin)))
			if err := conn.SetWriteDeadline(sent.Add(udpLoadTick)); err != nil {
				return err
			}
			if _, err := conn.Write(b[:64]); err != nil {
				return err
			}
			probes = append(probes, probe{sent: sent})
			next = next.Add(udpLoadTick)
			if !next.After(sent) {
				next = sent.Add(udpLoadTick)
			}
		}
		deadline := next
		if ctx.Err() != nil {
			if first == len(probes) {
				return nil
			}
			deadline = probes[first].sent.Add(udpLoadTimeout)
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
		if n != 64 || [16]byte(b[:16]) != id || b[16] != udpEcho {
			continue
		}
		e := udpDecode(b[:], received.Sub(origin))
		if e.Seq < first || e.Seq >= len(probes) {
			continue
		}
		p := &probes[e.Seq]
		rtt := received.Sub(p.sent)
		if p.rtt == 0 && rtt <= udpLoadTimeout && e.SentNS == p.sent.Sub(origin).Nanoseconds() {
			p.rtt = rtt
		}
	}
}
