package udp

import (
	"fmt"
	"net"
	"runtime"
	"slices"
	"syscall"

	"github.com/AbyssSkb/RouteBench/internal/report"
)

// KernelBytes is the unmodified getsockopt value, not usable payload capacity.
// No request means the OS default was left alone, not that a set failed.
type udpBuffer struct {
	RequestedBytes int   `json:",omitempty"`
	SetOK          *bool `json:",omitempty"`
	KernelBytes    *int  `json:",omitempty"`
}

type udpBuffers struct {
	Receive, Send udpBuffer
	LinuxDoubled  bool `json:",omitempty"`
}

func (b *udpBuffer) request(size int, set func(int) error) {
	b.RequestedBytes = size
	ok := set(size) == nil
	b.SetOK = &ok
}

func configureBuffers(conn *net.UDPConn, receive, send bool) *udpBuffers {
	b := &udpBuffers{LinuxDoubled: runtime.GOOS == "linux"}
	if receive {
		b.Receive.request(4<<20, conn.SetReadBuffer)
	}
	if send {
		b.Send.request(256<<10, conn.SetWriteBuffer)
	}
	// Read both options even after a rejected request or on a default socket.
	raw, err := conn.SyscallConn()
	if err != nil {
		return b
	}
	err = raw.Control(func(fd uintptr) {
		b.Receive.KernelBytes = kernelBytes(fd, syscall.SO_RCVBUF)
		b.Send.KernelBytes = kernelBytes(fd, syscall.SO_SNDBUF)
	})
	if err != nil {
		b.Receive.KernelBytes, b.Send.KernelBytes = nil, nil
	}
	return b
}

func kernelBytes(fd uintptr, option int) *int {
	n, err := bufferOption(fd, option)
	if err != nil {
		return nil
	}
	return &n
}

func (b *udpBuffers) report(r *report.Result, side string) {
	if b == nil { // No socket, or a server predating buffer reports.
		return
	}
	warn := func(message string) {
		if !slices.Contains(r.Warnings, message) {
			r.Warnings = append(r.Warnings, message)
		}
	}
	check := func(name string, buf udpBuffer) {
		if buf.SetOK != nil && !*buf.SetOK {
			warn(fmt.Sprintf("UDP %s %s buffer: failed to set %d bytes", side, name, buf.RequestedBytes))
		}
		if buf.KernelBytes == nil {
			warn(fmt.Sprintf("UDP %s %s buffer: kernel size unavailable", side, name))
			return
		}
		// Linux doubles the (possibly capped) request for bookkeeping.
		expected := buf.RequestedBytes
		if b.LinuxDoubled {
			expected *= 2
		}
		if buf.SetOK != nil && *buf.SetOK && *buf.KernelBytes < expected {
			warn(fmt.Sprintf("UDP %s %s buffer: kernel reports %d bytes, below %d expected for a %d-byte request", side, name, *buf.KernelBytes, expected, buf.RequestedBytes))
		}
	}
	check("receive", b.Receive)
	check("send", b.Send)
}
