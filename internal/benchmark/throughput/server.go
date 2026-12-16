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
	failures                        [len(stages)][]serverFailure
}

// A session admits each slot exactly once, in stage order. No replacements
// after a failed upgrade, timeout or reset.
func (b *State) claim(stage, slot int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if stage < 0 || stage >= len(stages) || stage != b.stage {
		return false
	}
	spec := stages[stage]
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
		if stage < 0 || stage >= len(stages) || stage != b.stage {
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
		if e1 != nil || e2 != nil || r.Method != "GET" || r.TLS == nil || r.ProtoMajor != 1 || r.ProtoMinor != 1 || r.ContentLength != 0 || r.Header.Get("Connection") != "Upgrade" || r.Header.Get("Upgrade") != upgradeProtocol {
			http.Error(w, "invalid throughput request", http.StatusBadRequest)
			return
		}
		if !sess.claim(stage, slot) {
			http.Error(w, "unexpected throughput stream", http.StatusConflict)
			return
		}
		defer sess.release()
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			sess.recordFailure(stage, slot, "setup", err)
			http.Error(w, "upgrade failed", http.StatusInternalServerError)
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(sess.Context, func() { conn.Close() })
		defer stop()
		phase := "setup"
		defer func() {
			if err != nil {
				sess.recordFailure(stage, slot, phase, err)
			}
		}()
		setup, cancel := context.WithTimeout(sess.Context, setupTimeout)
		defer cancel()
		if err = setup.Err(); err != nil {
			return
		}
		deadline, _ := setup.Deadline()
		if err = conn.SetDeadline(deadline); err != nil {
			return
		}
		if _, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+upgradeProtocol+"\r\n\r\n"); err != nil {
			return
		}
		phase = "barrier"
		if err = expectFrame(rw.Reader, 'G'); err != nil {
			return
		}
		spec := stages[stage]
		n := spec.down + spec.up
		epoch, err := sess.barrier(setup, n)
		if err != nil {
			return
		}
		if err = setup.Err(); err != nil {
			return
		}
		cancel()
		p := sess.Plan
		end := epoch.Add(p.Warmup + p.Window)
		if err = conn.SetDeadline(end.Add(drainLimit)); err != nil {
			return
		}
		if _, err = conn.Write([]byte{'A'}); err != nil {
			return
		}
		var summary any
		if slot < spec.down {
			summary, err = send(conn, rw.Reader, end, sess.Take)
		} else {
			summary, err = receive(conn, rw.Reader, epoch, p, sess.Take)
		}
		if err != nil {
			phase = transferPhase(epoch, p)
			return
		}
		phase = "summary"
		if err = conn.SetWriteDeadline(time.Now().Add(setupTimeout)); err != nil {
			return
		}
		// Publish completion before the client can observe the final summary.
		sess.finish(n)
		err = json.NewEncoder(conn).Encode(summary)
	})
}
