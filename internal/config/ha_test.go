package config

import (
	"strings"
	"testing"
	"time"
)

// haConfig returns a configuration with a session key (leader election needs
// one); server and ha are flow mappings without braces.
func haConfig(server, ha string) []byte {
	return []byte("auth: {mode: none}\nserver: {sessionKeyFile: /etc/quackmux/session/key" + server +
		"}\nha: {" + ha + "}\n")
}

func TestDeregistrationDelay(t *testing.T) {
	c, err := Parse(haConfig("", "enabled: true"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.HA.DeregistrationDelay.Duration; got != 3*time.Second {
		t.Errorf("default ha.deregistrationDelay = %s, want 3s", got)
	}
	c, err = Parse(haConfig("", "enabled: true, deregistrationDelay: 0s"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.HA.DeregistrationDelay.Duration; got != 0 {
		t.Errorf("explicit ha.deregistrationDelay 0s became %s", got)
	}
	// The drain starts after the delay: a delay as long as the drain, or
	// longer, takes nothing from it (it once counted towards
	// server.shutdownTimeout and had to be shorter).
	for name, raw := range map[string][]byte{
		"unused without HA":       haConfig(", drainTimeout: 2s", "deregistrationDelay: 5s"),
		"as long as the drain":    haConfig(", drainTimeout: 3s", "enabled: true, deregistrationDelay: 3s"),
		"longer than the drain":   haConfig(", drainTimeout: 10s", "enabled: true, deregistrationDelay: 30s"),
		"longer than the alias":   haConfig(", shutdownTimeout: 10s", "enabled: true, deregistrationDelay: 15s"),
		"without a drain":         haConfig(", drainTimeout: 0s", "enabled: true, deregistrationDelay: 1s"),
		"without a drain (alias)": haConfig(", shutdownTimeout: 0s", "enabled: true, deregistrationDelay: 1s"),
	} {
		c, err := Parse(raw)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !c.HA.DeregistrationDelay.IsSet() || c.HA.DeregistrationDelay.Duration == 0 {
			t.Errorf("%s: ha.deregistrationDelay %s, want the configured value", name, c.HA.DeregistrationDelay.Duration)
		}
	}
	for name, raw := range map[string][]byte{
		"negative":            haConfig("", "enabled: true, deregistrationDelay: -1s"),
		"negative without HA": haConfig("", "deregistrationDelay: -1s"),
	} {
		if _, err := Parse(raw); err == nil || !strings.Contains(err.Error(), "ha.deregistrationDelay must not be negative") {
			t.Errorf("%s: want an error about ha.deregistrationDelay, got %v", name, err)
		}
	}
}

// The default ha.deregistrationDelay no longer depends on the drain: 3s,
// also with a short server.drainTimeout or server.shutdownTimeout.
func TestDeregistrationDelayDefaultIsIndependentOfTheDrain(t *testing.T) {
	for _, server := range []string{"", ", drainTimeout: 1s", ", drainTimeout: 0s", ", shutdownTimeout: 1s", ", shutdownTimeout: 0s"} {
		c, err := Parse(haConfig(server, "enabled: true"))
		if err != nil {
			t.Errorf("server {%s} without ha.deregistrationDelay: %v", server, err)
			continue
		}
		if got := c.HA.DeregistrationDelay.Duration; got != 3*time.Second {
			t.Errorf("server {%s}: default ha.deregistrationDelay = %s, want 3s", server, got)
		}
	}
}

func TestHandoverTimeout(t *testing.T) {
	for _, ha := range []string{"enabled: true", "enabled: false", ""} {
		c, err := Parse(haConfig("", ha))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.HA.HandoverTimeout.Duration; got != 20*time.Second {
			t.Errorf("ha {%s}: default ha.handoverTimeout = %s, want 20s", ha, got)
		}
	}
	for _, v := range []string{"1ms", "1s", "10s", "29s", "29.999s"} {
		c, err := Parse(haConfig("", "enabled: true, handoverTimeout: "+v))
		if err != nil {
			t.Errorf("ha.handoverTimeout %s: %v", v, err)
			continue
		}
		if want, _ := time.ParseDuration(v); c.HA.HandoverTimeout.Duration != want {
			t.Errorf("ha.handoverTimeout %s became %s", v, c.HA.HandoverTimeout.Duration)
		}
	}
	// Positive and below the 30s http_timeout of clients that pin
	// ssl_fingerprint; checked with and without leader election, like the
	// sign of ha.deregistrationDelay.
	for _, ha := range []string{
		"enabled: true, handoverTimeout: 0s",
		"enabled: true, handoverTimeout: \"0\"",
		"enabled: true, handoverTimeout: -1s",
		"enabled: true, handoverTimeout: 30s",
		"enabled: true, handoverTimeout: 1m",
		"handoverTimeout: 45s",
	} {
		_, err := Parse(haConfig("", ha))
		if err == nil || !strings.Contains(err.Error(), "ha.handoverTimeout") || !strings.Contains(err.Error(), "below 30s") {
			t.Errorf("ha {%s}: want an error about ha.handoverTimeout, got %v", ha, err)
		}
	}
}
