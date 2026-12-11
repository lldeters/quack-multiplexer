package engine

import "testing"

func TestTerminationLabel(t *testing.T) {
	for reason, want := range map[string]string{
		"idle":              "idle",
		"failed: OOMKilled": "failed",
		"failed: " + GatewayDeadlinePassed + " at 2030-01-01T00:00:00Z: no gateway renewed it": "expired",
		GatewayDeadlinePassed + " at 2030-01-01T00:00:00Z":                                     "expired",
		"replaced (spec changed)": "replaced",
		reasonHandover:            "handover",
		"something new":           "other",
	} {
		if got := terminationLabel(reason); got != want {
			t.Errorf("terminationLabel(%q) = %q, want %q", reason, got, want)
		}
	}
}
