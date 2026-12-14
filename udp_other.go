//go:build !linux

package main

import "net"

// SO_RXQ_OVFL is Linux-specific. Absent counters are not zero-valued metrics.
func udpEnableDrops(*net.UDPConn) bool { return false }
func udpDropCount([]byte) uint32       { return 0 }
