package udp

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func TestUDPFailedStageRetainsBuffers(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "open failed", http.StatusBadGateway)
	}))
	defer s.Close()
	c := &benchmark.Client{Addr: s.Listener.Addr().String(), Base: s.URL, HTTP: s.Client(), Dialer: &net.Dialer{}}
	r, err := MeasureLatency(t.Context(), c)
	if err == nil || len(r.Metrics) != 0 {
		t.Fatalf("failed setup produced measurements: %v %+v", err, r.Metrics)
	}
	data, err := json.Marshal(r.Raw)
	if err != nil {
		t.Fatal(err)
	}
	var stages []struct {
		Failure       string          `json:"failure"`
		ClientBuffers socketBuffers   `json:"client_buffers"`
		ServerBuffers json.RawMessage `json:"server_buffers"`
		Upload        json.RawMessage `json:"upload"`
		Download      json.RawMessage `json:"download"`
	}
	if err := json.Unmarshal(data, &stages); err != nil || len(stages) != len(payloadSizes) {
		t.Fatalf("failed stage missing: %v %s", err, data)
	}
	stage := stages[0]
	if stage.Failure == "" || stage.ServerBuffers != nil || stage.Upload != nil || stage.Download != nil {
		t.Fatalf("unverified observations in failed stage: %s", data)
	}
	for _, buf := range []socketBuffer{stage.ClientBuffers.Receive, stage.ClientBuffers.Send} {
		if buf.RequestedBytes <= 0 || buf.SetOK == nil || buf.KernelBytes == nil {
			t.Fatalf("lost socket diagnostics: %s", data)
		}
	}
}

func TestUDPBufferWarnings(t *testing.T) {
	ok, failed := true, false
	kernel := 1500
	b := &socketBuffers{
		LinuxDoubled: true,
		Receive:      socketBuffer{RequestedBytes: 1000, SetOK: &ok, KernelBytes: &kernel},
		Send:         socketBuffer{KernelBytes: &kernel},
	}
	r := report.NewResult()
	// More than requested, but less than Linux would report without a cap.
	b.report(&r, "server")
	b.report(&r, "server")
	if len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "server receive") || !strings.Contains(r.Warnings[0], "1000 B") || !strings.Contains(r.Warnings[0], "1500 B") {
		t.Fatalf("missed cap or warned about an untouched buffer: %v", r.Warnings)
	}
	b.LinuxDoubled = false
	b.Send = socketBuffer{RequestedBytes: 1000, SetOK: &failed, KernelBytes: &kernel}
	b.report(&r, "client")
	if len(r.Warnings) != 2 || !strings.Contains(r.Warnings[1], "client send") || !strings.Contains(r.Warnings[1], "failed") {
		t.Fatalf("larger readback masked set failure: %v", r.Warnings)
	}
}
