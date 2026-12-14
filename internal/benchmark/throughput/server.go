package throughput

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

type State struct {
	*protocol.Session
	active                          int
	drained                         chan struct{}
	mu                              sync.Mutex
	stage, slots, arrived, finished int
	ready                           chan struct{}
	epoch                           time.Time
}

// A session admits each slot exactly once, in stage order. No replacements
// after a failed upgrade, timeout or reset.
func (b *State) claim(stage, slot int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if stage < 0 || stage >= len(bulkStages) || stage != b.stage {
		return false
	}
	spec := bulkStages[stage]
	if slot < 0 || slot >= spec.down+spec.up || b.slots&(1<<slot) != 0 {
		return false
	}
	if b.slots == 0 {
		b.ready = make(chan struct{})
	}
	b.slots |= 1 << slot
	if b.active == 0 {
		b.drained = make(chan struct{})
	}
	b.active++
	return true
}

func (b *State) barrier(ctx context.Context, n int) (time.Time, error) {
	b.mu.Lock()
	b.arrived++
	ready := b.ready
	if b.arrived == n {
		b.epoch = time.Now()
		close(ready)
	}
	b.mu.Unlock()
	select {
	case <-ready:
		return b.epoch, nil
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
}

func (b *State) finish(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.finished++
	if b.finished == n {
		b.stage++
		b.slots = 0
		b.arrived = 0
		b.finished = 0
	}
}

func (b *State) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.active--
	if b.active == 0 {
		close(b.drained)
	}
}

// A failed stream consumes its slot. Advance only after its handlers have
// stopped; never allow a second attempt at an already charged stage.
func (b *State) abandon(ctx context.Context, stage int) bool {
	for {
		b.mu.Lock()
		if stage < 0 || stage >= len(bulkStages) || stage != b.stage {
			done := stage >= 0 && stage+1 == b.stage
			b.mu.Unlock()
			return done
		}
		if b.active == 0 {
			b.stage++
			b.slots, b.arrived, b.finished = 0, 0, 0
			b.mu.Unlock()
			return true
		}
		drained := b.drained
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-drained:
		}
	}
}

func Register(mux *http.ServeMux, current func() *State) {
	mux.HandleFunc("POST /bulk/abandon/{stage}", func(w http.ResponseWriter, r *http.Request) {
		a := current()
		stage, err := strconv.Atoi(r.PathValue("stage"))
		if a == nil || err != nil || !a.abandon(r.Context(), stage) {
			http.Error(w, "cannot advance stage", http.StatusConflict)
			return
		}
		json.NewEncoder(w).Encode(true)
	})
	mux.HandleFunc("GET /bulk/{stage}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		sess := current()
		if sess == nil || r.Header.Get("Authorization") != "Bearer "+sess.Token {
			http.Error(w, "inactive session", http.StatusForbidden)
			return
		}
		stage, e1 := strconv.Atoi(r.PathValue("stage"))
		slot, e2 := strconv.Atoi(r.PathValue("slot"))
		if e1 != nil || e2 != nil || r.Method != "GET" || r.TLS == nil || r.ProtoMajor != 1 || r.ProtoMinor != 1 || r.ContentLength != 0 || r.Header.Get("Connection") != "Upgrade" || r.Header.Get("Upgrade") != bulkUpgrade {
			http.Error(w, "invalid bulk request", http.StatusBadRequest)
			return
		}
		if !sess.claim(stage, slot) {
			http.Error(w, "unexpected bulk stream", http.StatusConflict)
			return
		}
		defer sess.release()
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			http.Error(w, "upgrade failed", http.StatusInternalServerError)
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(sess.Context, func() { conn.SetDeadline(time.Now()) })
		defer stop()
		setup, cancel := context.WithTimeout(sess.Context, bulkSetup)
		defer cancel()
		deadline, _ := setup.Deadline()
		if conn.SetDeadline(deadline) != nil || setup.Err() != nil {
			return
		}
		if _, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+bulkUpgrade+"\r\n\r\n"); err != nil {
			return
		}
		if err = bulkExpect(rw.Reader, 'G'); err != nil {
			return
		}
		spec := bulkStages[stage]
		n := spec.down + spec.up
		epoch, err := sess.barrier(setup, n)
		if err != nil {
			return
		}
		p := sess.Plan
		if conn.SetDeadline(epoch.Add(p.Warmup+p.Window+bulkDrain)) != nil || sess.Context.Err() != nil {
			return
		}
		if _, err = conn.Write([]byte{'A'}); err != nil {
			return
		}
		var summary any
		if slot < spec.down {
			summary, err = bulkSend(conn, rw.Reader, epoch.Add(p.Warmup+p.Window), sess.Take)
		} else {
			summary, err = bulkReceive(conn, rw.Reader, epoch, p, sess.Take)
		}
		if err != nil {
			return
		}
		// Publish completion before the client can observe the final summary.
		sess.finish(n)
		json.NewEncoder(conn).Encode(summary)
	})
}
