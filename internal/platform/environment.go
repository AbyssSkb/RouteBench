package platform

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Environment struct {
	HostStats
	Started time.Time `json:"started"`
	Flags   []string  `json:"flags,omitempty"`
}

// HostStats contains the measurements shared by session snapshots and reports.
type HostStats struct {
	OS                   string   `json:"os"`
	Arch                 string   `json:"arch"`
	Interface            string   `json:"interface"`
	CPUs                 int      `json:"cpus"`
	Samples              int      `json:"samples"`
	PeakCPUPercent       *float64 `json:"peak_cpu_pct,omitempty"`
	MaxCoreEquivalentPct *float64 `json:"max_core_equivalent_pct,omitempty"`
	PreflightMbps        *float64 `json:"preflight_mbps,omitempty"`
	ReceiveErrors        *uint64  `json:"receive_errors,omitempty"`
	TransmitErrors       *uint64  `json:"transmit_errors,omitempty"`
}

type Monitor struct {
	mu               sync.Mutex
	env              Environment
	stop             context.CancelCauseFunc
	local            string
	peer             string
	dialer           *net.Dialer
	start            time.Time
	cpu, idle, total float64
	last             time.Time
	initial          *linkCounters
}
type linkCounters struct{ bytes, rxerr, txerr uint64 }

func link(name string) *linkCounters {
	b, e := os.ReadFile("/proc/net/dev")
	if e != nil {
		return nil
	}
	for _, l := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(l, ":")
		if !ok || strings.TrimSpace(k) != name {
			continue
		}
		f := strings.Fields(v)
		if len(f) < 16 {
			return nil
		}
		n := func(i int) uint64 { x, _ := strconv.ParseUint(f[i], 10, 64); return x }
		return &linkCounters{n(0) + n(8), n(2) + n(3), n(10) + n(11)}
	}
	return nil
}
func systemTimes() (idle, total float64) {
	b, e := os.ReadFile("/proc/stat")
	if e != nil {
		return
	}
	f := strings.Fields(strings.SplitN(string(b), "\n", 2)[0])
	if len(f) < 9 {
		return
	}
	for i, s := range f[1:9] {
		v, _ := strconv.ParseFloat(s, 64)
		total += v
		if i == 3 || i == 4 {
			idle += v
		}
	}
	return
}
func Outbound(peer string, d *net.Dialer) (string, string) {
	c, e := d.Dial("udp4", net.JoinHostPort(peer, "9"))
	if e != nil {
		return "", ""
	}
	defer c.Close()
	ip := c.LocalAddr().(*net.UDPAddr).IP
	ns, _ := net.Interfaces()
	for _, n := range ns {
		aa, _ := n.Addrs()
		for _, a := range aa {
			if v, ok := a.(*net.IPNet); ok && v.IP.Equal(ip) {
				return n.Name, ip.String()
			}
		}
	}
	return "", ip.String()
}
func Observe(ctx context.Context, peer string, d *net.Dialer, stop context.CancelCauseFunc) *Monitor {
	name, local := Outbound(peer, d)
	now := time.Now()
	host := HostStats{Interface: name, OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU()}
	m := &Monitor{stop: stop, local: local, peer: peer, start: now, last: now, env: Environment{HostStats: host, Started: now.UTC()}, cpu: processSeconds(), initial: link(name)}
	m.dialer = d
	m.idle, m.total = systemTimes()
	if name == "" {
		m.env.Flags = append(m.env.Flags, "route interface unavailable")
	}
	go func() {
		timer := time.NewTicker(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				m.sample()
			}
		}
	}()
	return m
}
func (m *Monitor) sample() {
	now := time.Now()
	name, local := Outbound(m.peer, m.dialer)
	cpu := processSeconds()
	idle, total := systemTimes()
	v := link(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	e := &m.env
	e.Samples++
	if local != m.local || name != e.Interface || now.Sub(m.last) > 5*time.Second || now.Round(0).Sub(m.start.Round(0))-now.Sub(m.start) > 3*time.Second {
		if !slices.Contains(e.Flags, "route changed or clock/scheduler discontinuity") {
			e.Flags = append(e.Flags, "route changed or clock/scheduler discontinuity")
		}
		if m.stop != nil {
			m.stop(fmt.Errorf("route or system clock changed"))
		}
	}
	if total > m.total {
		peak(&e.PeakCPUPercent, 100*(1-(idle-m.idle)/(total-m.total)))
	}
	if cpu >= 0 && cpu >= m.cpu && m.cpu >= 0 {
		peak(&e.MaxCoreEquivalentPct, 100*(cpu-m.cpu)/now.Sub(m.last).Seconds())
	}
	if m.initial != nil && v != nil && v.bytes >= m.initial.bytes && v.rxerr >= m.initial.rxerr && v.txerr >= m.initial.txerr {
		if e.Samples == 1 {
			x := float64(v.bytes-m.initial.bytes) * 8e-6 / now.Sub(m.start).Seconds()
			e.PreflightMbps = &x
		}
		rx := v.rxerr - m.initial.rxerr
		tx := v.txerr - m.initial.txerr
		e.ReceiveErrors = &rx
		e.TransmitErrors = &tx
	}
	m.cpu = cpu
	m.idle = idle
	m.total = total
	m.last = now
}
func peak(p **float64, v float64) {
	if *p == nil || v > **p {
		*p = &v
	}
}
func (m *Monitor) Snapshot() Environment {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.env
	e.Flags = append([]string(nil), e.Flags...)
	if e.PeakCPUPercent != nil && *e.PeakCPUPercent >= 90 {
		e.Flags = append(e.Flags, fmt.Sprintf("peak system CPU: %.1f%%", *e.PeakCPUPercent))
	}
	if e.MaxCoreEquivalentPct != nil && *e.MaxCoreEquivalentPct >= 95 {
		e.Flags = append(e.Flags, fmt.Sprintf("peak process CPU: %.2f cores", *e.MaxCoreEquivalentPct/100))
	}
	if e.PreflightMbps != nil && *e.PreflightMbps > 5 {
		e.Flags = append(e.Flags, fmt.Sprintf("initial interface traffic: %.2f Mbps", *e.PreflightMbps))
	}
	if e.ReceiveErrors != nil && (*e.ReceiveErrors > 0 || *e.TransmitErrors > 0) {
		e.Flags = append(e.Flags, fmt.Sprintf("interface errors or drops: %d received, %d sent", *e.ReceiveErrors, *e.TransmitErrors))
	}
	return e
}
