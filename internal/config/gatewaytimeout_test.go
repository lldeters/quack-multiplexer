package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestGatewayTimeoutDefaultsAndOverrides(t *testing.T) {
	c, err := Parse([]byte("auth: {mode: none}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Engine.GatewayTimeout.Duration; got != 2*time.Hour {
		t.Errorf("default %s, want 2h", got)
	}
	// The default outlasts the engine lease of sessions twice.
	c, err = Parse([]byte("auth: {mode: none}\nsession: {backendHeartbeatTimeout: 90m}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Engine.GatewayTimeout.Duration; got != 3*time.Hour {
		t.Errorf("default with a 90m engine lease %s, want 3h", got)
	}

	c, err = Parse([]byte(`
auth: {mode: none}
engine: {gatewayTimeout: "0"}
profiles:
  default: {}
  short: {gatewayTimeout: 30m}
  long: {gatewayTimeout: 6h}
  same: {gatewayTimeout: 30m}
`))
	if err != nil {
		t.Fatal(err)
	}
	for profile, want := range map[string]time.Duration{"default": 0, "short": 30 * time.Minute, "long": 6 * time.Hour, "unknown": 0} {
		if got := c.EngineGatewayTimeout(profile); got != want {
			t.Errorf("EngineGatewayTimeout(%s) = %s, want %s", profile, got, want)
		}
	}
	if got := c.GatewayTimeouts(); !slices.Equal(got, []time.Duration{30 * time.Minute, 6 * time.Hour}) {
		t.Errorf("GatewayTimeouts %v", got)
	}

	// profileDefaults and extends pass it on like the other profile fields;
	// 0 in a profile switches it off for that profile only.
	c, err = Parse([]byte(`
auth: {mode: none}
profileDefaults: {gatewayTimeout: 4h}
profiles:
  default: {}
  child: {extends: none}
  none: {gatewayTimeout: "0"}
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.EngineGatewayTimeout("default") != 4*time.Hour || c.EngineGatewayTimeout("child") != 0 || c.EngineGatewayTimeout("none") != 0 {
		t.Errorf("inherited: default %s, child %s, none %s", c.EngineGatewayTimeout("default"),
			c.EngineGatewayTimeout("child"), c.EngineGatewayTimeout("none"))
	}
	if got := c.GatewayTimeouts(); !slices.Equal(got, []time.Duration{2 * time.Hour, 4 * time.Hour}) {
		t.Errorf("GatewayTimeouts %v", got)
	}
}

func TestGatewayTimeoutValidation(t *testing.T) {
	for _, tc := range []struct{ yaml, want string }{
		{"engine: {gatewayTimeout: 4m}\n", "engine.gatewayTimeout (4m0s) must be 0 (off) or at least 5m0s"},
		{"engine: {gatewayTimeout: -1h}\n", "engine.gatewayTimeout (-1h0m0s) must be 0 (off) or at least 5m0s"},
		{"profiles: {default: {}, p: {gatewayTimeout: 90s}}\n", "profiles.p.gatewayTimeout (1m30s) must be 0 (off) or at least 5m0s"},
	} {
		if _, err := Parse([]byte("auth: {mode: none}\n" + tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%q: %v, want %q", tc.yaml, err, tc.want)
		}
	}
	for _, ok := range []string{"engine: {gatewayTimeout: 5m}\n", "profiles: {default: {gatewayTimeout: \"0\"}}\n"} {
		if _, err := Parse([]byte("auth: {mode: none}\n" + ok)); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
}

func TestGatewayRenewInterval(t *testing.T) {
	for timeout, want := range map[time.Duration]time.Duration{
		2 * time.Minute: time.Minute, 4 * time.Minute: time.Minute, 30 * time.Minute: 150 * time.Second,
		time.Hour: 5 * time.Minute, 2 * time.Hour: 10 * time.Minute, 24 * time.Hour: 10 * time.Minute,
	} {
		if got := GatewayRenewInterval(timeout); got != want {
			t.Errorf("GatewayRenewInterval(%s) = %s, want %s", timeout, got, want)
		}
	}
}

// A deadline that may run out while sessions could still come back after a
// gateway outage is allowed (the kind test uses one), with a warning.
func TestGatewayTimeoutWarnings(t *testing.T) {
	warnings := func(yaml string) []string {
		t.Helper()
		c, err := Parse([]byte("auth: {mode: none}\n" + yaml))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, w := range c.Warnings() {
			if strings.Contains(w, "gatewayTimeout") {
				out = append(out, w)
			}
		}
		return out
	}
	if w := warnings("provider: {type: kubernetes}\n"); len(w) != 0 {
		t.Errorf("defaults: %v", w)
	}
	w := warnings("provider: {type: kubernetes}\nengine: {gatewayTimeout: 1h}\nprofiles: {default: {}, p: {gatewayTimeout: 5m}, none: {gatewayTimeout: \"0\"}}\n")
	if len(w) != 2 || !strings.Contains(w[0], "engine.gatewayTimeout (1h0m0s) is short") ||
		!strings.Contains(w[0], "use at least 1h8m") || !strings.Contains(w[1], "profiles.p.gatewayTimeout (5m0s) is short") ||
		!strings.Contains(w[1], "use at least 1h8m") {
		t.Errorf("short deadlines: %v", w)
	}
	// The suggestion is the shortest value without a warning: the renewal
	// interval grows with the timeout.
	if w := warnings("provider: {type: kubernetes}\nengine: {gatewayTimeout: 68m}\n"); len(w) != 0 {
		t.Errorf("68m: %v", w)
	}
	if w := warnings("provider: {type: kubernetes}\nengine: {gatewayTimeout: 67m}\n"); len(w) != 1 {
		t.Errorf("67m: %v", w)
	}
	for _, lease := range []time.Duration{time.Minute, 30 * time.Minute, time.Hour, 25 * time.Hour} {
		d := shortestSafeGatewayTimeout(lease)
		if d-GatewayRenewInterval(d)-gatewayDeadlineSlack <= lease ||
			(d-time.Minute)-GatewayRenewInterval(d-time.Minute)-gatewayDeadlineSlack > lease {
			t.Errorf("shortestSafeGatewayTimeout(%s) = %s is not the shortest safe minute", lease, d)
		}
	}
	// Only the kubernetes provider has deadlines.
	if w := warnings("provider: {type: process}\nengine: {gatewayTimeout: 1h}\n"); len(w) != 0 {
		t.Errorf("provider process: %v", w)
	}
}
