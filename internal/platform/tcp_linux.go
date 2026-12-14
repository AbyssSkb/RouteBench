package platform

import (
	"encoding/binary"
	"syscall"
	"unsafe"
)

func bulkSocketInfo(fd uintptr) *TCPCounters {
	// Linux UAPI struct tcp_info extends the frozen syscall.TCPInfo.
	// Check optlen; older kernels expose segment counters but not byte counts.
	var info [216]byte
	size := uint32(len(info))
	_, _, errno := syscall.Syscall6(syscall.SYS_GETSOCKOPT, fd, syscall.IPPROTO_TCP, syscall.TCP_INFO, uintptr(unsafe.Pointer(&info[0])), uintptr(unsafe.Pointer(&size)), 0)
	if errno != 0 || size < 160 {
		return nil
	}
	order := binary.NativeEndian
	out := &TCPCounters{RetransSegments: order.Uint32(info[100:]), DataSegments: order.Uint32(info[156:])}
	if size >= 216 {
		out.SentBytes = order.Uint64(info[200:])
		out.RetransBytes = order.Uint64(info[208:])
	}
	return out
}
