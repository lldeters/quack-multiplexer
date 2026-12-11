package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// drainWarnings returns the warnings about the shutdown of a configuration.
func drainWarnings(c *Config) []string {
	return slices.DeleteFunc(c.Warnings(), func(w string) bool {
		return !strings.Contains(w, "shutdownTimeout") && !strings.Contains(w, "drainTimeout") && !strings.Contains(w, "shut down")
	})
}

// server.drainTimeout defaults to 30s without leader election (every second
// of it is an outage of a Recreate rollout) and to 9m with it (a successor
// serves meanwhile; within the 600s of the cluster autoscaler).
func TestDrainTimeoutDefaults(t *testing.T) {
	for ha, want := range map[string]time.Duration{
		"":               30 * time.Second,
		"enabled: false": 30 * time.Second,
		"enabled: true":  9 * time.Minute,
	} {
		c, err := Parse(haConfig("", ha))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Server.DrainTimeout.Duration; got != want {
			t.Errorf("ha {%s}: default server.drainTimeout = %s, want %s", ha, got, want)
		}
		if w := drainWarnings(c); len(w) != 0 {
			t.Errorf("ha {%s}: warnings for the defaults: %q", ha, w)
		}
	}
	// An explicit value wins, also 0s (no drain).
	for _, ha := range []string{"", "enabled: true"} {
		for v, want := range map[string]time.Duration{"0s": 0, `"0"`: 0, "45s": 45 * time.Second, "1m30s": 90 * time.Second, "120": 2 * time.Minute} {
			c, err := Parse(haConfig(", drainTimeout: "+v, ha))
			if err != nil {
				t.Fatalf("ha {%s}, server.drainTimeout %s: %v", ha, v, err)
			}
			if got := c.Server.DrainTimeout.Duration; got != want {
				t.Errorf("ha {%s}: server.drainTimeout %s became %s", ha, v, got)
			}
		}
	}
	for _, server := range []string{", drainTimeout: -1s", ", shutdownTimeout: -1s"} {
		field := "server.drainTimeout"
		if strings.Contains(server, "shutdownTimeout") {
			field = "server.shutdownTimeout"
		}
		if _, err := Parse(haConfig(server, "")); err == nil || !strings.Contains(err.Error(), field+" must not be negative") {
			t.Errorf("server {%s}: want an error that %s must not be negative, got %v", server, field, err)
		}
	}
}

// server.shutdownTimeout is the deprecated name of server.drainTimeout: used
// when server.drainTimeout is not set, with a warning; ignored, with another
// warning, when both are set.
func TestShutdownTimeoutAlias(t *testing.T) {
	for _, ha := range []string{"", "enabled: true"} {
		c, err := Parse(haConfig(", shutdownTimeout: 45s", ha))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Server.DrainTimeout.Duration; got != 45*time.Second {
			t.Errorf("ha {%s}: server.shutdownTimeout 45s gives server.drainTimeout %s, want 45s", ha, got)
		}
		w := strings.Join(drainWarnings(c), "\n")
		if !strings.Contains(w, "server.shutdownTimeout (45s) is deprecated, rename it to server.drainTimeout") {
			t.Errorf("ha {%s}: no deprecation warning: %q", ha, w)
		}
		if strings.Contains(w, "is ignored") {
			t.Errorf("ha {%s}: the alias in use is reported as ignored: %q", ha, w)
		}

		// Both: server.drainTimeout wins, the old name is ignored.
		c, err = Parse(haConfig(", drainTimeout: 2m, shutdownTimeout: 45s", ha))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Server.DrainTimeout.Duration; got != 2*time.Minute {
			t.Errorf("ha {%s}: both set: server.drainTimeout %s, want 2m", ha, got)
		}
		w = strings.Join(drainWarnings(c), "\n")
		if !strings.Contains(w, "server.shutdownTimeout (45s) is ignored, server.drainTimeout (2m0s) applies") {
			t.Errorf("ha {%s}: both set: no warning that server.shutdownTimeout is ignored: %q", ha, w)
		}
		if strings.Contains(w, "is deprecated, rename") {
			t.Errorf("ha {%s}: both set: the rename warning is wrong here: %q", ha, w)
		}
	}
	// An explicit 0s alias is a value too: no drain, not the default.
	c, err := Parse(haConfig(", shutdownTimeout: 0s", "enabled: true"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Server.DrainTimeout.Duration; got != 0 {
		t.Errorf("server.shutdownTimeout 0s gives server.drainTimeout %s, want 0s", got)
	}
}

// The shutdown budget is the drain, with leader election plus the handover,
// the removal of the leader label (2s, LabelRemovalTimeout) and the
// deregistration delay before it. The label removal counts since it can
// take its 2s when the API server is slow; before, the budget left it out.
func TestShutdownBudget(t *testing.T) {
	for _, tc := range []struct {
		server, ha string
		want       time.Duration
		sum        string
	}{
		{"", "", 30 * time.Second, "server.drainTimeout"},
		{"", "enabled: true", 20*time.Second + 2*time.Second + 3*time.Second + 9*time.Minute,
			"ha.handoverTimeout + 2s + ha.deregistrationDelay + server.drainTimeout"},
		{", drainTimeout: 1m", "handoverTimeout: 10s, deregistrationDelay: 30s", time.Minute, "server.drainTimeout"}, // HA off: only the drain
		{", drainTimeout: 1m", "enabled: true, handoverTimeout: 10.5s, deregistrationDelay: 0.7s", 73200 * time.Millisecond, ""},
		{", shutdownTimeout: 2m", "enabled: true", 20*time.Second + 2*time.Second + 3*time.Second + 2*time.Minute, ""},
		{", drainTimeout: 0s", "enabled: true, deregistrationDelay: 0s", 22 * time.Second, ""},
	} {
		c, err := Parse(haConfig(tc.server, tc.ha))
		if err != nil {
			t.Fatal(err)
		}
		if got := c.ShutdownBudget(); got != tc.want {
			t.Errorf("server {%s}, ha {%s}: ShutdownBudget %s, want %s", tc.server, tc.ha, got, tc.want)
		}
		if got := c.ShutdownBudgetSum(); tc.sum != "" && got != tc.sum {
			t.Errorf("server {%s}, ha {%s}: ShutdownBudgetSum %q, want %q", tc.server, tc.ha, got, tc.sum)
		}
	}
}

// A shutdown longer than the 600s of the cluster autoscaler, and a long
// drain without leader election (a Recreate rollout is an outage for its
// whole length), are warned about; both only for the kubernetes provider.
func TestShutdownWarnings(t *testing.T) {
	const capWarning = "to which the cluster autoscaler caps the grace period"
	const longWarning = "is long for a gateway without leader election"
	for _, tc := range []struct {
		name, server, ha string
		want             []string // substrings; none for no warning
	}{
		// With HA the 2s of the label removal count (before they did not:
		// a deregistrationDelay of 30s was at the cap).
		{"HA defaults: 575s", "", "enabled: true", nil},
		{"HA at the cap: 600s", ", drainTimeout: 9m", "enabled: true, deregistrationDelay: 28s", nil},
		{"HA above the cap", ", drainTimeout: 9m", "enabled: true, deregistrationDelay: 29s",
			[]string{"the gateway may take 10m1s to shut down (ha.handoverTimeout + 2s + ha.deregistrationDelay + server.drainTimeout + 10s), more than the 10m0s " + capWarning}},
		{"HA, long drain", ", drainTimeout: 1h", "enabled: true", []string{"may take 1h0m35s to shut down", capWarning}},
		{"HA, alias above the cap", ", shutdownTimeout: 10m", "enabled: true",
			[]string{"is deprecated", "may take 10m35s to shut down", capWarning}},
		{"no HA, default", "", "", nil},
		{"no HA, a minute", ", drainTimeout: 1m", "", nil},
		{"no HA, longer", ", drainTimeout: 61s", "", []string{"server.drainTimeout (1m1s) " + longWarning, "use ha.enabled for long drains"}},
		{"no HA, above the cap", ", drainTimeout: 591s", "",
			[]string{"may take 10m1s to shut down (server.drainTimeout + 10s)", capWarning, longWarning}},
		{"no HA, at the cap", ", drainTimeout: 590s", "", []string{longWarning}},
		{"no HA, alias", ", shutdownTimeout: 5m", "", []string{"is deprecated", "server.drainTimeout (5m0s) " + longWarning}},
		{"HA settings without HA", ", drainTimeout: 30s", "handoverTimeout: 29s, deregistrationDelay: 10m", nil},
	} {
		c, err := Parse(haConfig(tc.server, tc.ha))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		w := drainWarnings(c)
		joined := strings.Join(w, "\n")
		for _, want := range tc.want {
			if !strings.Contains(joined, want) {
				t.Errorf("%s: no warning with %q in %q", tc.name, want, w)
			}
		}
		if len(tc.want) == 0 && len(w) != 0 {
			t.Errorf("%s: unexpected warnings %q", tc.name, w)
		}
		for _, absent := range []string{capWarning, longWarning} {
			if !strings.Contains(strings.Join(tc.want, "\n"), absent) && strings.Contains(joined, absent) {
				t.Errorf("%s: unexpected warning with %q: %q", tc.name, absent, w)
			}
		}
	}

	// Other providers do not run with Recreate or under the cluster
	// autoscaler: only the alias warnings remain.
	c, err := Parse([]byte(`
auth: {mode: none}
server: {drainTimeout: 1h, shutdownTimeout: 1h}
provider:
  type: static
  static:
    engines: [{name: e1, url: "http://127.0.0.1:1", token: t, shareLevel: USER}]
`))
	if err != nil {
		t.Fatal(err)
	}
	if w := drainWarnings(c); len(w) != 1 || !strings.Contains(w[0], "is ignored") {
		t.Errorf("static provider: want only the warning about the ignored alias, got %q", w)
	}
}
