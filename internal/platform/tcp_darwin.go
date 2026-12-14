package platform

import (
	"encoding/binary"
	"syscall"
	"unsafe"
)

func bulkSocketInfo(fd uintptr) *TCPCounters {
	// XNU tcp_connection_info (64-bit ABI), tcpi_txbytes and tcpi_txretransmitbytes.
	const tcpConnectionInfo = 0x106
	var info [256]byte
	size := uint32(len(info))
	_, _, errno := syscall.Syscall6(syscall.SYS_GETSOCKOPT, fd, syscall.IPPROTO_TCP, tcpConnectionInfo, uintptr(unsafe.Pointer(&info[0])), uintptr(unsafe.Pointer(&size)), 0)
	if errno != 0 || size < 80 {
		return nil
	}
	return &TCPCounters{SentBytes: binary.NativeEndian.Uint64(info[64:]), RetransBytes: binary.NativeEndian.Uint64(info[72:])}
}
