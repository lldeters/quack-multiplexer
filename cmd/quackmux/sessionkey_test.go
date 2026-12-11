package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"quackmux/internal/config"
)

func TestPreviousSessionKeys(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	old, older, empty := write("old", "old-session-key-0123456789\n"), write("older", " older-session-key-0123456789 "), write("empty", "\n")
	cfg := &config.Config{}
	cfg.Server.PreviousSessionKeyFiles = []string{old, older}
	keys, err := previousSessionKeys(cfg)
	if err != nil || len(keys) != 2 || string(keys[0]) != "old-session-key-0123456789" || string(keys[1]) != "older-session-key-0123456789" {
		t.Fatalf("keys %q, %v", keys, err)
	}
	cfg.Server.PreviousSessionKeyFiles = []string{empty}
	if _, err := previousSessionKeys(cfg); err == nil || !strings.Contains(err.Error(), "is empty") {
		t.Fatalf("empty file: %v", err)
	}
	cfg.Server.PreviousSessionKeyFiles = []string{filepath.Join(dir, "missing")}
	if _, err := previousSessionKeys(cfg); err == nil || !strings.Contains(err.Error(), "read previous session key") {
		t.Fatalf("missing file: %v", err)
	}
}
