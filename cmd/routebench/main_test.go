package main

import (
	"context"
	"os"
	"path/filepath"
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
