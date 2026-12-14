//go:build !windows

package platform

import (
	"syscall"
)

func processSeconds() float64 {
	var r syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &r) != nil {
		return -1
	}
	return float64(r.Utime.Nano()+r.Stime.Nano()) / 1e9
}
