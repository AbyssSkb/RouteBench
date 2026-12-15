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
type socketBuffer struct {
	RequestedBytes int   `json:"requested_bytes,omitempty"`
	SetOK          *bool `json:"set_ok,omitempty"`
	KernelBytes    *int  `json:"kernel_bytes,omitempty"`
}

type socketBuffers struct {
	Receive      socketBuffer `json:"receive"`
	Send         socketBuffer `json:"send"`
	LinuxDoubled bool         `json:"linux_doubled,omitempty"`
}

func (b *socketBuffer) request(size int, set func(int) error) {
	b.RequestedBytes = size
	ok := set(size) == nil
	b.SetOK = &ok
}

func configureBuffers(conn *net.UDPConn, receive, send bool) *socketBuffers {
	b := &socketBuffers{LinuxDoubled: runtime.GOOS == "linux"}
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

func (b *socketBuffers) report(r *report.Result, side string) {
	if b == nil {
		return
	}
	warn := func(message string) {
		if !slices.Contains(r.Warnings, message) {
			r.Warnings = append(r.Warnings, message)
		}
	}
	check := func(name string, buf socketBuffer) {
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
