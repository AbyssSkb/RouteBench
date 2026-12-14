package protocol

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/platform"
)

const Version = "0.2.0"
const DefaultPort = "8443"
const Name = "routebench/1"

type Plan struct {
	Handshakes                             int
	Interval                               time.Duration
	UDPPackets                             int // per size per direction
	UDPTick, StepTime, Warmup, Window, Bin time.Duration
	HTTPSRequests                          int
}

var Standard = Plan{300, 500 * time.Millisecond, 2000, 20 * time.Millisecond, 5 * time.Second, 3 * time.Second, 20 * time.Second, time.Second, 30}

const SessionTTL = 15 * time.Minute

type Envelope struct {
	Token, Version, Protocol, Peer string
	Plan                           Plan
	Limit                          int64
	Environment                    platform.Environment
}
type FinalState struct {
	Used        int64
	Environment platform.Environment
	Limited     bool
}

var ErrSessionRejected = errors.New("session rejected")

func ResponseError(code int, detail string) error {
	if code == http.StatusForbidden || code == http.StatusTooManyRequests || code == http.StatusUnauthorized {
		return fmt.Errorf("%w: %s", ErrSessionRejected, detail)
	}
	return errors.New(detail)
}

// Session carries the shared admission and accounting rules for one run.
type Session struct {
	Context context.Context
	Token   string
	IP      string
	Plan    Plan
	Take    func(int64) bool
}
