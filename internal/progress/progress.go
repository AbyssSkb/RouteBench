package progress

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Keep timing-sensitive probes independent of terminal speed. Only phase
// boundaries and the display goroutine write; completions update counters.
type Progress struct {
	out                  io.Writer
	terminal             bool
	done, stopped        chan struct{}
	output               sync.Mutex
	state                sync.Mutex
	label, detail        string
	start                time.Time
	count, total, failed int
}

func Start(out io.Writer) *Progress {
	p := &Progress{out: out, done: make(chan struct{}), stopped: make(chan struct{})}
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
func (p *Progress) Close() { close(p.done); <-p.stopped; p.clear() }
func (p *Progress) clear() {
	if p.terminal {
		fmt.Fprint(p.out, "\r\033[2K")
	}
}
func (p *Progress) draw() {
	p.state.Lock()
	label, detail, start := p.label, p.detail, p.start
	count, total, failed := p.count, p.total, p.failed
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
	if detail != "" {
		suffix += " · " + detail
	}
	ending := "\n"
	if p.terminal {
		ending = ""
	}
	p.clear()
	fmt.Fprintf(p.out, "%s%s  %02d:%02d%s", label, suffix, elapsed/60, elapsed%60, ending)
}
func (p *Progress) Begin(label string, total int) {
	if p == nil {
		return
	}
	p.output.Lock()
	defer p.output.Unlock()
	p.state.Lock()
	p.label, p.detail, p.start = label, "", time.Now()
	p.count, p.total, p.failed = 0, total, 0
	p.state.Unlock()
	p.draw()
}
func (p *Progress) Detail(detail string) {
	if p == nil {
		return
	}
	p.output.Lock()
	defer p.output.Unlock()
	p.state.Lock()
	p.detail = detail
	p.state.Unlock()
	p.draw()
}
func (p *Progress) Completed(failed bool) {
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
func (p *Progress) Note(format string, args ...any) {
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
