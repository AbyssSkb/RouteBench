package main

import (
	"crypto/tls"
	"net"
)

// Sender kernel counters span the entire framed transfer (including warmup,
// TLS and drain), not just the application goodput bins.
type bulkCounters struct {
	SentBytes, RetransBytes       uint64
	DataSegments, RetransSegments uint32
}

func bulkTCP(conn net.Conn) *bulkCounters {
	if t, ok := conn.(*tls.Conn); ok {
		conn = t.NetConn()
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil
	}
	var info *bulkCounters
	if raw.Control(func(fd uintptr) { info = bulkSocketInfo(fd) }) != nil {
		return nil
	}
	return info
}

func bulkDelta(a, b *bulkCounters) *bulkCounters {
	if a == nil || b == nil || b.SentBytes < a.SentBytes || b.RetransBytes < a.RetransBytes {
		return nil
	}
	d := &bulkCounters{SentBytes: b.SentBytes - a.SentBytes, RetransBytes: b.RetransBytes - a.RetransBytes, DataSegments: b.DataSegments - a.DataSegments, RetransSegments: b.RetransSegments - a.RetransSegments}
	if d.SentBytes == 0 && d.DataSegments == 0 {
		return nil
	}
	return d
}
