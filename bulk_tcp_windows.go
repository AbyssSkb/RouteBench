package main

import (
	"encoding/binary"
	"syscall"
)

func bulkSocketInfo(fd uintptr) *bulkCounters {
	// mstcpip.h: _WSAIORW(IOC_VENDOR,39), TCP_INFO_v0 (Win10 1703+).
	const sioTCPInfo = 0xd8000027
	var version [4]byte
	var info [88]byte
	var size uint32
	err := syscall.WSAIoctl(syscall.Handle(fd), sioTCPInfo, &version[0], 4, &info[0], uint32(len(info)), &size, nil, 0)
	if err != nil || size < 72 {
		return nil
	}
	return &bulkCounters{SentBytes: binary.LittleEndian.Uint64(info[48:]), RetransBytes: uint64(binary.LittleEndian.Uint32(info[68:]))}
}
