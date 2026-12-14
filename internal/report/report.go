package report

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"text/tabwriter"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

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
}

type Result struct {
	Failure  string             `json:",omitempty"`
	Metrics  map[string]float64 // ASCII dot-separated names, suffix units _ms _pct _mbps etc.; omit unavailable
	Raw      any
	Warnings []string `json:",omitempty"`
}

func NewResult() Result { return Result{Metrics: make(map[string]float64)} }

func Milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func Render(w io.Writer, r Report) {
	fmt.Fprintf(w, "%s [%s]\n", r.Target, r.Status)
	t := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	for _, section := range []string{"tcp", "udp", "bulk", "https"} {
		metrics := r.Phases[section].Metrics
		for _, name := range slices.Sorted(maps.Keys(metrics)) {
			fmt.Fprintf(t, "%s.%s\t%.6g\n", section, name, metrics[name])
		}
	}
	t.Flush()
	for _, messages := range [][]string{r.Problems, r.Client.Flags, r.Server.Flags} {
		for _, message := range messages {
			fmt.Fprintf(w, "! %q\n", message)
		}
	}
}
