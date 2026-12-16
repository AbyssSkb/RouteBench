package progress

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
		p := Start(&b)
		defer p.Close()
		p.Begin("TCP", 300)
		p.Completed(false)
		p.Detail("UDP 512 B")
		p.Completed(true)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if !strings.Contains(b.String(), "2/300  failed: 1 · UDP 512 B  00:05") || strings.Contains(b.String(), "\r") {
			t.Fatalf("missing log heartbeat: %q", b.String())
		}
		p.Note("TCP P95 82 ms")
		p.Begin("UDP", 0)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		_, after, ok := strings.Cut(b.String(), "TCP P95 82 ms\n")
		if !ok || strings.Contains(after, "/300") || strings.Contains(after, "512 B") || !strings.Contains(after, "UDP  00:05") {
			t.Fatalf("stale stage: %q", b.String())
		}
	})
}
