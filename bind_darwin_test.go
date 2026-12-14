package main

import (
	"net"
	"testing"
)

func TestPinnedRoute(t *testing.T) {
	serverClient, _ := localPair(t, scaledPlan(), 32<<20)
	_, port, _ := net.SplitHostPort(serverClient.addr)
	roots := serverClient.tls.RootCAs
	if _, err := newClient(t.Context(), "example.com:"+port, roots, scaledPlan(), "127.0.0.1", "missing-interface", ""); err == nil {
		t.Fatal("missing interface silently accepted")
	}
	if _, err := newClient(t.Context(), "example.com:"+port, roots, scaledPlan(), "invalid", "lo0", ""); err == nil {
		t.Fatal("invalid address silently accepted")
	}
	c, err := newClient(t.Context(), "example.com:"+port, roots, scaledPlan(), "127.0.0.1", "lo0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.http.CloseIdleConnections()
	var env envelope
	if err := c.control(t.Context(), "/start", &env); err != nil {
		t.Fatal(err)
	}
	c.token = env.Token
	if name, _ := outbound("127.0.0.1", c.dialer); name != "lo0" {
		t.Fatal("wrong route", name)
	}
	if r, err := c.measureUDP(t.Context()); err != nil || len(r.Metrics) == 0 {
		t.Fatal("UDP on pinned route", err)
	}
	var end finalState
	if err := c.control(t.Context(), "/end", &end); err != nil {
		t.Fatal(err)
	}
	wrong, err := newClient(t.Context(), "invalid.example:"+port, roots, scaledPlan(), "127.0.0.1", "lo0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.http.CloseIdleConnections()
	if err := wrong.control(t.Context(), "/start", &env); err == nil {
		t.Fatal("accepted wrong TLS name")
	}
}
