package server

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func readCharge(t *testing.T, p Policy) int64 {
	t.Helper()
	var l ledger
	data, err := os.ReadFile(p.File)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &l); err != nil {
		t.Fatal(err)
	}
	return l.Reserved
}

func TestLedgerPersistentAndFailClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	p := Policy{File: path, PerRun: 10, Daily: 20}
	now := time.Date(2026, 8, 12, 23, 55, 0, 0, time.UTC)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for range 2 {
		a, err := p.reserve(now)
		if err != nil || !a.take(ctx, cancel, 10) || a.settle() != nil {
			t.Fatal("cannot charge", err)
		}
	}
	if _, err := p.reserve(now); err == nil {
		t.Fatal("oversold")
	}
	if _, err := p.reserve(now.Add(10 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.reserve(now); err == nil {
		t.Fatal("corrupted ledger accepted")
	}
}

func TestQuotaMeteredRemainder(t *testing.T) {
	p := Policy{filepath.Join(t.TempDir(), "quota"), 8 << 30, 32 << 30}
	now := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for i := range 31 {
		a, err := p.reserve(now)
		if err != nil {
			t.Fatal(i, err)
		}
		if !a.take(ctx, cancel, 1<<30) || a.settle() != nil || a.settle() != nil || a.take(ctx, cancel, 1) {
			t.Fatal("settlement not final")
		}
		if readCharge(t, p) != int64(i+1)<<30 {
			t.Fatal("overcharge")
		}
	}
	a, err := p.reserve(now)
	if err != nil || a.limit != 1<<30 {
		t.Fatal("remaining quota unavailable", err)
	}
	if !a.take(ctx, cancel, 1<<30) || a.take(ctx, cancel, 1) || !a.limited || a.settle() != nil {
		t.Fatal("cap not enforced")
	}
	if _, err = p.reserve(now); err == nil {
		t.Fatal("daily budget exceeded")
	}
}
func TestQuotaCrashBound(t *testing.T) {
	p := Policy{filepath.Join(t.TempDir(), "quota"), 8 << 30, 32 << 30}
	now := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, err := p.reserve(now)
	if err != nil {
		t.Fatal(err)
	}
	if !a.take(ctx, cancel, 1) || !a.take(ctx, cancel, quotaBlock) {
		t.Fatal("charge failed")
	}
	b, err := p.reserve(now)
	if err != nil {
		t.Fatal(err)
	}
	if b.base < a.used || b.base-a.used >= quotaBlock {
		t.Fatal("invalid recovery", b.base, a.used)
	}
}
func TestQuotaCancellation(t *testing.T) {
	g := gate{svc: &Server{Plan: protocol.Standard}, budget: Policy{filepath.Join(t.TempDir(), "quota"), 1000, 1000}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := g.admit(ctx, "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	s := g.current()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 10 {
				if !s.Take(2) {
					t.Error("unexpected refusal")
					return
				}
			}
		})
	}
	wg.Wait()
	cancel()
	if s.Take(1) {
		t.Fatal("cancelled session spent credit")
	}
	next, err := g.admit(t.Context(), "127.0.0.1")
	if err != nil || next.Limit != 840 || readCharge(t, g.budget) != 160 {
		t.Fatal("lost credit on cancellation", next.Limit, err)
	}
}
