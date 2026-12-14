package main

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Keep timing-sensitive probes independent of terminal speed. Only phase
// boundaries and the display goroutine write; completions update counters.
type progress struct {
	out                  io.Writer
	terminal             bool
	done, stopped        chan struct{}
	output               sync.Mutex
	state                sync.Mutex
	label                string
	start                time.Time
	count, total, failed int
}

func startProgress(out io.Writer) *progress {
	p := &progress{out: out, done: make(chan struct{}), stopped: make(chan struct{})}
	if f, ok := out.(*os.File); ok {
		if info, e := f.Stat(); e == nil {
			p.terminal = info.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "dumb"
		}
	}
	period := 5 * time.Second
	if p.terminal {
		period = time.Second
	}
	go func() {
		defer close(p.stopped)
		t := time.NewTicker(period)
		defer t.Stop()
		for {
			select {
			case <-p.done:
				return
			case <-t.C:
				p.output.Lock()
				p.draw()
				p.output.Unlock()
			}
		}
	}()
	return p
}
func (p *progress) close() { close(p.done); <-p.stopped; p.clear() }
func (p *progress) clear() {
	if p.terminal {
		fmt.Fprint(p.out, "\r\033[2K")
	}
}
func (p *progress) draw() {
	p.state.Lock()
	label, start, count, total, failed := p.label, p.start, p.count, p.total, p.failed
	p.state.Unlock()
	if label == "" {
		return
	}
	now := time.Now()
	elapsed := int(now.Sub(start) / time.Second)
	suffix := ""
	if total > 0 {
		suffix = fmt.Sprintf("  %d/%d", count, total)
		if failed > 0 {
			suffix += fmt.Sprintf("  failed: %d", failed)
		}
	}
	ending := "\n"
	if p.terminal {
		ending = ""
	}
	p.clear()
	fmt.Fprintf(p.out, "%s  %s%s  %02d:%02d%s", now.Format("15:04:05"), label, suffix, elapsed/60, elapsed%60, ending)
}
func (p *progress) begin(label string, total int) {
	if p == nil {
		return
	}
	p.output.Lock()
	defer p.output.Unlock()
	p.state.Lock()
	p.label, p.start, p.count, p.total, p.failed = label, time.Now(), 0, total, 0
	p.state.Unlock()
	p.draw()
}
func (p *progress) completed(failed bool) {
	if p == nil {
		return
	}
	p.state.Lock()
	p.count++
	if failed {
		p.failed++
	}
	p.state.Unlock()
}
func (p *progress) note(format string, args ...any) {
	if p == nil {
		return
	}
	p.output.Lock()
	defer p.output.Unlock()
	p.state.Lock()
	p.label = ""
	p.state.Unlock()
	p.clear()
	fmt.Fprintln(p.out, fmt.Sprintf(format, args...))
}
func metric(m map[string]float64, key, unit string) string {
	if x, ok := m[key]; ok {
		return fmt.Sprintf("%.2f%s", x, unit)
	}
	return "N/A"
}
