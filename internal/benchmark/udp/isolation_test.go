package udp

import (
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
)

// Exercise actual UDP challenges, payloads and result collection over loopback.
func localUDP(t *testing.T, interrupt func(*State, int)) (*benchmark.Client, *State) {
	t.Helper()
	a := recoveryServer(t).current()
	a.Plan.UDPPackets = 8
	a.Plan.UDPTick = 5 * time.Millisecond
	a.Plan.StepTime = 192 * time.Millisecond
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	mux := http.NewServeMux()
	Register(t.Context(), mux, conn, func() *State { return a })
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/udp/open" {
			mux.ServeHTTP(w, r)
			return
		}
		i, _ := strconv.Atoi(r.URL.Query().Get("stage"))
		if interrupt != nil {
			// Require fresh proof to exercise expiry even on a scaled-down plan.
			r.Header.Del("X-UDP-Proof")
		}
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, r)
		if interrupt != nil && resp.Code == http.StatusOK {
			a.mu.Lock()
			interrupt(a, i)
			a.mu.Unlock()
		}
		w.WriteHeader(resp.Code)
		w.Write(resp.Body.Bytes())
	}))
	t.Cleanup(h.Close)
	return &benchmark.Client{Token: a.Token, Addr: conn.LocalAddr().String(), Base: h.URL, HTTP: h.Client(), Dialer: &net.Dialer{}, Plan: a.Plan}, a
}

func TestSizeSurvivesExpiredVerification(t *testing.T) {
	t.Parallel()
	c, a := localUDP(t, func(a *State, i int) {
		if i == 1 {
			a.trial.expires = time.Now().Add(-time.Second)
		}
	})
	r, err := MeasureLatency(t.Context(), c)
	if err == nil || r.Metrics["64.upload.sent"] != 8 || r.Metrics["1200.download.sent"] != 8 {
		t.Fatal("valid sizes lost", err, r.Metrics)
	}
	for _, key := range []string{"512.upload.loss_pct", "512.download.loss_pct", "upload.loss_pct", "rtt_loss_pct"} {
		if _, ok := r.Metrics[key]; ok {
			t.Fatal("invalid loss or aggregate", key)
		}
	}
	trace := c.UDPStages[1]
	server := a.Traces()[1]
	if !slices.Equal(trace.Attempts, []string{"timeout", "timeout", "timeout"}) || trace.FailureAt != "address_verification" || !server.Expired || server.Received != 3 || server.Replies != 0 {
		t.Fatal(trace, server)
	}
	if a.Traces()[2].Replies != 1 || c.UDPStages[2].Reused {
		t.Fatal("did not revalidate after failure")
	}
}

func TestFailureDoesNotSuppressOtherDirectionOrNextRate(t *testing.T) {
	t.Parallel()
	c, a := localUDP(t, func(a *State, i int) {
		if i == firstUpload || i == firstUpload+1 || i == firstDownload {
			a.trial.expires = time.Now().Add(-time.Second)
		}
	})
	r, err := MeasureThroughput(t.Context(), c)
	if err == nil || r.Metrics["download.5.sent"] == 0 {
		t.Fatal("independent rates missing", err, r.Metrics)
	}
	if _, ok := r.Metrics["download.1.loss_pct"]; ok {
		t.Fatal("invented loss at failed rate")
	}
	if c.UDPStages[2].Status != "skipped" || a.Traces()[firstUpload+2].Received != 0 {
		t.Fatal("continued after consecutive errors")
	}
}

// Drive the same three slots regardless of the local scheduler's rate
// accuracy: a short loopback run can legitimately hit the 95% stop rule.
func TestDownloadRecoveryAfterMissingFiveMbpsProof(t *testing.T) {
	t.Parallel()
	c, a := localUDP(t, func(a *State, i int) {
		if i == firstDownload+1 {
			a.trial.expires = time.Now().Add(-time.Second)
		}
	})
	s, err := newSeries(c, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.resume = true // Earlier uploads were abandoned.
	for i := firstDownload; i <= firstDownload+2; i++ {
		trace := newTrace(c, i)
		result, err := s.collect(t.Context(), c, trace, stageAt(c.Plan, i))
		s.finish(trace, result, err)
		if i == firstDownload+1 {
			if err == nil || trace.FailureAt != "address_verification" || result.observations != nil {
				t.Fatal("invalid 5 Mbps stage", trace)
			}
		} else if err != nil || len(result.DownloadReceipts) == 0 {
			t.Fatal("missing verified download", trace.Name, err)
		}
	}
	if a.Traces()[firstDownload+2].Replies == 0 {
		t.Fatal("10 Mbps did not verify the new binding")
	}
}

func TestRecentBindingRotation(t *testing.T) {
	s := recoveryServer(t)
	a := s.current()
	peer := netip.MustParseAddrPort("127.0.0.1:9000")
	old := recoveryProof(t, s, peer, recoveryOpen(t, s, firstUpload, 200))
	finish := func(proof string) {
		w := httptest.NewRecorder()
		s.run(w, recoveryRequest("run", proof))
		if w.Body.String() != "ok" {
			t.Fatal(w.Code)
		}
		w = httptest.NewRecorder()
		s.result(w, recoveryRequest("result", proof))
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
	}
	finish(old)
	w := httptest.NewRecorder()
	s.open(w, recoveryRequest("open?stage="+strconv.Itoa(firstUpload+1), old))
	if w.Body.Len() != 32 || a.trial.peer != peer {
		t.Fatal("verified peer not preserved")
	}
	fresh := hex.EncodeToString(w.Body.Bytes()[16:])
	w = httptest.NewRecorder()
	s.run(w, recoveryRequest("run", old))
	if w.Code != 403 {
		t.Fatal("stale proof accepted")
	}
	finish(fresh)
	a.verifiedUntil = time.Now().Add(-time.Second)
	w = httptest.NewRecorder()
	s.open(w, recoveryRequest("open?stage="+strconv.Itoa(firstUpload+2), fresh))
	if w.Body.Len() != 16 || a.trial.peer.IsValid() {
		t.Fatal("expired peer reused")
	}
	w = httptest.NewRecorder()
	s.open(w, recoveryRequest("open?stage="+strconv.Itoa(firstUpload+1)+"&resume=1", fresh))
	if w.Code != 409 {
		t.Fatal("replayed retired transfer")
	}
}
