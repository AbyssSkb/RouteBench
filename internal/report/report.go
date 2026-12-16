package report

import (
	"encoding/json"
	"io"
	"strings"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

// Phase keys are shared by metrics, samples and diagnostics.
const (
	TCPLatency    = "tcp_latency"
	UDPLatency    = "udp_latency"
	UDPThroughput = "udp_throughput"
	TCPThroughput = "tcp_throughput"
	HTTPS         = "https"
)

type UDPStage struct {
	Index     int                      `json:"index"`
	Name      string                   `json:"name"`
	Status    string                   `json:"status"`
	Attempts  []string                 `json:"challenge_attempts,omitempty"`
	Reused    bool                     `json:"reused_binding,omitempty"`
	Detail    string                   `json:"detail,omitempty"`
	FailureAt string                   `json:"failure_at,omitempty"`
	Server    *protocol.UDPServerTrace `json:"server,omitempty"`
}

type Report struct {
	Protocol, ClientVersion, ServerVersion string
	Target, Endpoint, SourceID             string
	Plan                                   protocol.Plan
	Started, Finished                      time.Time
	Status                                 string
	LimitBytes, PayloadBytes               int64
	Client, Server                         platform.Environment
	Phases                                 map[string]Result
	Problems                               []string
	UDPStages                              []*UDPStage
}

type Result struct {
	Metrics  map[string]float64 // Paths are relative to the phase. Missing means unavailable.
	Raw      any
	Failure  string
	Warnings []string
}

func NewResult() Result { return Result{Metrics: make(map[string]float64)} }

func Milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// Expand metric paths once at the JSON boundary, not while probes are running.
func nested(metrics map[string]float64) map[string]any {
	root := make(map[string]any)
	for path, value := range metrics {
		node := root
		for {
			key, rest, more := strings.Cut(path, ".")
			if !more {
				node[key] = value
				break
			}
			if node[key] == nil {
				node[key] = make(map[string]any)
			}
			node = node[key].(map[string]any)
			path = rest
		}
	}
	return root
}

type host struct {
	platform.HostStats
	StartedAt time.Time `json:"started_at"`
}

type environment struct {
	Client host `json:"client,omitzero"`
	Server host `json:"server,omitzero"`
}

type phaseDiagnostics struct {
	Failure  string   `json:"failure,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

type diagnostics struct {
	UDPStages []*UDPStage                 `json:"udp_stages,omitempty"`
	Session   []string                    `json:"session,omitempty"`
	Client    []string                    `json:"client,omitempty"`
	Server    []string                    `json:"server,omitempty"`
	Phases    map[string]phaseDiagnostics `json:"phases,omitempty"`
}

// WriteJSON shares the original samples with the encoder; the UDP timelines
// can be much larger than all of the computed metrics together.
func (r Report) WriteJSON(w io.Writer) error {
	env := environment{
		Client: host{r.Client.HostStats, r.Client.Started},
		Server: host{r.Server.HostStats, r.Server.Started},
	}
	diag := diagnostics{
		UDPStages: r.UDPStages,
		Session:   r.Problems, Client: r.Client.Flags, Server: r.Server.Flags,
		Phases: make(map[string]phaseDiagnostics),
	}
	metrics := make(map[string]map[string]any, len(r.Phases))
	samples := make(map[string]any, len(r.Phases))
	for name, phase := range r.Phases {
		if len(phase.Metrics) != 0 {
			metrics[name] = nested(phase.Metrics)
		}
		if phase.Raw != nil {
			samples[name] = phase.Raw
		}
		if phase.Failure != "" || len(phase.Warnings) != 0 {
			diag.Phases[name] = phaseDiagnostics{phase.Failure, phase.Warnings}
		}
	}
	return json.NewEncoder(w).Encode(struct {
		Protocol      string                    `json:"protocol"`
		ClientVersion string                    `json:"client_version"`
		ServerVersion string                    `json:"server_version,omitempty"`
		Status        string                    `json:"status"`
		Target        string                    `json:"target"`
		Endpoint      string                    `json:"endpoint"`
		SourceID      string                    `json:"source_id,omitempty"`
		Started       time.Time                 `json:"started_at"`
		Finished      time.Time                 `json:"finished_at"`
		LimitBytes    int64                     `json:"payload_limit_bytes"`
		PayloadBytes  int64                     `json:"payload_bytes"`
		Plan          protocol.Plan             `json:"plan"`
		Environment   environment               `json:"environment"`
		Metrics       map[string]map[string]any `json:"metrics"`
		Samples       map[string]any            `json:"samples"`
		Diagnostics   diagnostics               `json:"diagnostics"`
	}{
		Protocol: r.Protocol, ClientVersion: r.ClientVersion, ServerVersion: r.ServerVersion,
		Status: r.Status, Target: r.Target, Endpoint: r.Endpoint, SourceID: r.SourceID,
		Started: r.Started, Finished: r.Finished, LimitBytes: r.LimitBytes, PayloadBytes: r.PayloadBytes,
		Plan: r.Plan, Environment: env, Metrics: metrics, Samples: samples, Diagnostics: diag,
	})
}
