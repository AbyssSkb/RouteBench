package protocol

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/platform"
)

const Version = "0.9.0"
const DefaultPort = "8443"
const Name = "routebench/5"
const UDPEchoTimeout = 2 * time.Second

// UDPStepMbps sets the target rates in wire order for each direction.
var UDPStepMbps = [...]int{1, 5, 10, 25, 50, 100}

type Plan struct {
	Handshakes    int           `json:"tcp_attempts"`
	Interval      time.Duration `json:"tcp_interval_ns"`
	UDPPackets    int           `json:"udp_packets_per_size_per_direction"`
	UDPTick       time.Duration `json:"udp_interval_ns"`
	StepTime      time.Duration `json:"udp_step_ns"`
	Warmup        time.Duration `json:"warmup_ns"`
	Window        time.Duration `json:"window_ns"`
	Bin           time.Duration `json:"bin_ns"`
	HTTPSRequests int           `json:"https_cold_requests"`
}

var Standard = Plan{
	Handshakes: 300, Interval: 250 * time.Millisecond,
	UDPPackets: 2000, UDPTick: 10 * time.Millisecond,
	StepTime: 5 * time.Second, Warmup: 3 * time.Second,
	Window: 20 * time.Second, Bin: time.Second, HTTPSRequests: 30,
}

const SessionTTL = 15 * time.Minute

type Envelope struct {
	Token, Version, Protocol, Peer string
	Plan                           Plan
	Limit                          int64
	Environment                    platform.Environment
}

// No endpoint, token or proof is included in the handshake transcript.
type UDPServerTrace struct {
	Received     int     `json:"received"`
	Replies      int     `json:"replies_sent"`
	WriteErrors  int     `json:"reply_errors,omitempty"`
	Expired      bool    `json:"expired,omitempty"`
	PeerMismatch bool    `json:"peer_mismatch,omitempty"`
	SocketDrops  *uint32 `json:"observed_socket_drops,omitempty"`
}

type FinalState struct {
	Used        int64
	Environment platform.Environment
	Limited     bool
	UDP         map[int]UDPServerTrace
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
