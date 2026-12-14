package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type ledger struct {
	Day      string
	Reserved int64
}
type Policy struct {
	File          string
	PerRun, Daily int64
}

// Only one session owns the ledger at a time. Persist an upper bound ahead
// of traffic, then replace it with usage on close. A crash costs <128 MiB
// of unused credit, without a synchronous disk write for every TCP block.
const quotaBlock int64 = 128 << 20

type account struct {
	mu                sync.Mutex
	p                 Policy
	l                 ledger
	base, limit, used int64
	limited, closed   bool
	err               error
}

func (p Policy) reserve(now time.Time) (*account, error) {
	l := ledger{}
	b, err := os.ReadFile(p.File)
	if err == nil {
		if json.Unmarshal(b, &l) != nil || l.Day == "" || l.Reserved < 0 {
			return nil, errors.New("quota state invalid")
		}
	} else if !os.IsNotExist(err) {
		return nil, errors.New("quota state unreadable")
	}
	day := now.UTC().Format(time.DateOnly)
	if l.Day > day {
		return nil, errors.New("clock moved backwards")
	}
	if l.Day != day {
		l.Day = day
		l.Reserved = 0
	}
	if p.PerRun <= 0 || l.Reserved >= p.Daily {
		return nil, errors.New("daily payload budget exhausted")
	}
	return &account{p: p, l: l, base: l.Reserved, limit: min(p.PerRun, p.Daily-l.Reserved)}, nil
}

func (a *account) take(ctx context.Context, cancel context.CancelFunc, n int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || ctx.Err() != nil {
		return false
	}
	if n < 0 || n > a.limit-a.used {
		a.limited = true
		cancel()
		return false
	}
	next := a.used + n
	if next > a.l.Reserved-a.base {
		a.l.Reserved = a.base + next + min(quotaBlock-1, a.limit-next)
		if err := a.p.save(a.l); err != nil {
			a.err = err
			cancel()
			return false
		}
	}
	a.used = next
	return true
}

// Called under gate.mu before a successor can use the same quota file.
func (a *account) settle() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed {
		a.closed = true
		if a.err == nil && a.l.Reserved != a.base+a.used {
			a.l.Reserved = a.base + a.used
			a.err = a.p.save(a.l)
		}
	}
	return a.err
}

func (p Policy) save(l ledger) error {
	f, err := os.CreateTemp(filepath.Dir(p.File), ".routebench-*")
	if err != nil {
		return errors.New("cannot create quota state")
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(l)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil || os.Rename(f.Name(), p.File) != nil {
		return errors.New("cannot persist quota state")
	}
	return nil
}
