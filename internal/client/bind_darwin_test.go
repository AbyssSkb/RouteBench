package client

import (
	"net"
	"testing"

	"github.com/AbyssSkb/RouteBench/internal/benchmark/udp"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func TestPinnedRoute(t *testing.T) {
	serverClient, _ := localPair(t, scaledPlan(), 32<<20)
	_, port, _ := net.SplitHostPort(serverClient.Addr)
	roots := serverClient.TLS.RootCAs
	if _, err := New(t.Context(), "example.com:"+port, roots, scaledPlan(), "127.0.0.1", "missing-interface", ""); err == nil {
		t.Fatal("missing interface silently accepted")
	}
	if _, err := New(t.Context(), "example.com:"+port, roots, scaledPlan(), "invalid", "lo0", ""); err == nil {
		t.Fatal("invalid address silently accepted")
	}
	c, err := New(t.Context(), "example.com:"+port, roots, scaledPlan(), "127.0.0.1", "lo0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.HTTP.CloseIdleConnections()
	var env protocol.Envelope
	if err := c.Control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.Token = env.Token
	if name, _ := platform.Outbound("127.0.0.1", c.Dialer); name != "lo0" {
		t.Fatal("wrong route", name)
	}
	if r, err := udp.Measure(t.Context(), c); err != nil || len(r.Metrics) == 0 {
		t.Fatal("UDP on pinned route", err)
	}
	var end protocol.FinalState
	if err := c.Control(t.Context(), "/end", &end); err != nil {
		t.Fatal(err)
	}
	wrong, err := New(t.Context(), "invalid.example:"+port, roots, scaledPlan(), "127.0.0.1", "lo0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.HTTP.CloseIdleConnections()
	if err := wrong.Control(t.Context(), "/start", &env); err == nil {
		t.Fatal("accepted wrong TLS name")
	}
}
