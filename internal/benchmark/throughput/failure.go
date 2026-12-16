package throughput

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
)

type serverFailure struct {
	Stream   int    `json:"stream"`
	Phase    string `json:"phase"`
	Category string `json:"category"`
}

// Never put an underlying error (addresses, paths, TLS details) on the wire.
func failureCategory(err error) string {
	var netErr net.Error
	switch {
	case errors.Is(err, errReservation):
		return errReservation.Error()
	case errors.Is(err, errFrame):
		return errFrame.Error()
	case errors.Is(err, errEarlyEnd):
		return errEarlyEnd.Error()
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection reset"
	case errors.Is(err, syscall.EPIPE):
		return "broken pipe"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected EOF"
	case errors.Is(err, net.ErrClosed), errors.Is(err, io.ErrClosedPipe):
		return "connection closed"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "I/O error"
	}
}

func (b *State) recordFailure(stage, slot int, phase string, err error) {
	failure := serverFailure{Stream: slot, Phase: phase, Category: failureCategory(err)}
	b.mu.Lock()
	defer b.mu.Unlock()
	// Each slot is claimed once. Keep its evidence even if writing the
	// summary fails after finish has advanced to the next stage.
	b.failures[stage] = append(b.failures[stage], failure)
}

// ServeFailure is called by the authenticated session gate, even after a
// reservation failure cancels the data sockets. It never advances a stage.
func (b *State) ServeFailure(w http.ResponseWriter, r *http.Request) {
	stage, err := strconv.Atoi(r.URL.Query().Get("stage"))
	if err != nil || stage < 0 || stage >= len(stages) {
		http.Error(w, "invalid throughput stage", http.StatusBadRequest)
		return
	}
	// Cancellation can close a socket before its handler records the error.
	// Bound the wait even if a sibling never made it through the barrier.
	b.mu.Lock()
	if b.active > 0 {
		drained := b.drained
		b.mu.Unlock()
		select {
		case <-drained:
		case <-time.After(time.Second):
		case <-r.Context().Done():
			return
		}
		b.mu.Lock()
	}
	failures := b.failures[stage]
	b.mu.Unlock()
	if failures == nil {
		failures = []serverFailure{}
	}
	json.NewEncoder(w).Encode(failures)
}

func (f serverFailure) valid() bool {
	switch f.Phase {
	case "setup", "barrier", "warmup", "measurement", "drain", "summary":
	default:
		return false
	}
	switch f.Category {
	case errReservation.Error(), errFrame.Error(), errEarlyEnd.Error(), "timeout", "connection reset",
		"broken pipe", "unexpected EOF", "connection closed", "canceled", "I/O error":
		return true
	}
	return false
}

func withServerFailure(ctx context.Context, c *benchmark.Client, stage int, run *trial, err error) error {
	if ctx.Err() != nil {
		return err
	}
	query, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	var failures []serverFailure
	count := len(run.Down) + len(run.Up)
	if c.Control(query, fmt.Sprintf("/bulk/failure?stage=%d", stage), &failures) != nil || len(failures) > count {
		return err
	}
	// Keep every stream's evidence in the report, but only surface one
	// observation alongside the original client error in the summary.
	var first *serverFailure
	for i := range failures {
		f := &failures[i]
		if f.Stream < 0 || f.Stream >= count || !f.valid() {
			continue
		}
		s := run.stream(f.Stream)
		s.ServerFailure = f
		if first == nil || f.Category == errReservation.Error() {
			first = f
		}
	}
	if first == nil {
		return err
	}
	return fmt.Errorf("server stream %d: %s: %s; %w", first.Stream, first.Phase, first.Category, err)
}
