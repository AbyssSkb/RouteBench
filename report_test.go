package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProtectPriorReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prior.json")
	if e := os.WriteFile(path, []byte("old"), 0600); e != nil {
		t.Fatal(e)
	}
	err := execute(context.Background(), []string{"run", "-out", path, "127.0.0.1:8443"})
	if !os.IsExist(err) {
		t.Fatal(err)
	}
	b, e := os.ReadFile(path)
	if e != nil || string(b) != "old" {
		t.Fatal("previous report modified")
	}
}
func TestIncompatiblePlanClosesSession(t *testing.T) {
	c, s := localPair(t, scaledPlan(), 100)
	c.p.Handshakes++
	var log bytes.Buffer
	r, err := c.run(t.Context(), &log)
	if err == nil || !strings.Contains(err.Error(), "incompatible") || r.Status != "incomplete" || len(r.Problems) == 0 || s.current() != nil {
		t.Fatal("incompatible plan did not fail cleanly", err, r.Status)
	}
}
