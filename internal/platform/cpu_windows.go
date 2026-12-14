package platform

import (
	"syscall"
)

func processSeconds() float64 {
	h, e := syscall.GetCurrentProcess()
	if e != nil {
		return -1
	}
	var start, end, k, u syscall.Filetime
	if syscall.GetProcessTimes(h, &start, &end, &k, &u) != nil {
		return -1
	}
	ticks := func(t syscall.Filetime) uint64 { return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime) }
	return float64(ticks(k)+ticks(u)) / 1e7
}
