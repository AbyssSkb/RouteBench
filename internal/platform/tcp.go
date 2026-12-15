package platform

import (
	"crypto/tls"
	"net"
)

// Sender kernel counters span the entire framed transfer (including warmup,
// TLS and drain), not just the application goodput bins.
type TCPCounters struct {
	SentBytes       uint64 `json:"sent_bytes"`
	RetransBytes    uint64 `json:"retransmitted_bytes"`
	DataSegments    uint32 `json:"data_segments"`
	RetransSegments uint32 `json:"retransmitted_segments"`
}

func TCPInfo(conn net.Conn) *TCPCounters {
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
	var info *TCPCounters
	if raw.Control(func(fd uintptr) { info = bulkSocketInfo(fd) }) != nil {
		return nil
	}
	return info
}

func TCPDelta(a, b *TCPCounters) *TCPCounters {
	if a == nil || b == nil || b.SentBytes < a.SentBytes || b.RetransBytes < a.RetransBytes {
		return nil
	}
	d := &TCPCounters{SentBytes: b.SentBytes - a.SentBytes, RetransBytes: b.RetransBytes - a.RetransBytes, DataSegments: b.DataSegments - a.DataSegments, RetransSegments: b.RetransSegments - a.RetransSegments}
	if d.SentBytes == 0 && d.DataSegments == 0 {
		return nil
	}
	return d
}
