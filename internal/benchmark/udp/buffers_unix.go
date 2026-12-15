//go:build unix

package udp

import "syscall"

func bufferOption(fd uintptr, option int) (int, error) {
	return syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, option)
}
