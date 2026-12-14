package main

import (
	"bytes"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestProgressHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b bytes.Buffer
		p := startProgress(&b)
		defer p.close()
		p.begin("TCP", 300)
		p.completed(false)
		p.completed(true)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if !strings.Contains(b.String(), "2/300  failed: 1  00:05") || strings.Contains(b.String(), "\r") {
			t.Fatalf("missing log heartbeat: %q", b.String())
		}
		p.note("TCP P95 82 ms")
		p.begin("UDP", 0)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		_, after, ok := strings.Cut(b.String(), "TCP P95 82 ms\n")
		if !ok || strings.Contains(after, "/300") || !strings.Contains(after, "UDP  00:05") {
			t.Fatalf("stale stage: %q", b.String())
		}
	})
}
