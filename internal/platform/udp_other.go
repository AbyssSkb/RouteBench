//go:build !linux

package platform

import (
	"net"
)

// SO_RXQ_OVFL is Linux-specific. Absent counters are not zero-valued metrics.
func EnableUDPDrops(*net.UDPConn) bool { return false }
func UDPDropCount([]byte) uint32       { return 0 }
