package proxy_test

import (
	"strings"
	"testing"
)

// The token options memory and cpu (or their headers) choose the engine
// size within the profile's sizing.
func TestSizeOptions(t *testing.T) {
	h := newHarness(t, `
profiles:
  default:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi}}
`, nil)
	sizes := func() map[string]int {
		out := map[string]int{}
		for _, v := range h.engines.List() {
			out[v.Size]++
		}
		return out
	}
	h.connect("tok?user=alice", nil)
	h.connect("tok?user=alice&memory=8Gi", nil)
	h.connect("tok?user=alice&memory=8GiB", nil) // the same size, the same engine
	h.connect("tok?user=alice", map[string]string{"X-Quackmux-Memory": "6Gi"})
	h.connect("tok?user=alice&memory=4Gi", nil) // the profile's own size
	got := sizes()
	if len(got) != 3 || got[""] != 1 || got["memory=8Gi"] != 1 || got["memory=6Gi"] != 1 {
		t.Fatalf("engines by size %v", got)
	}
	for token, want := range map[string]string{
		"tok?user=alice&memory=9Gi":                    `memory 9Gi is above the maximum 8Gi of profile "default"`,
		"tok?user=alice&memory=8%20Gi":                 `invalid option memory "8 Gi"`,
		"tok?user=alice&cpu=2":                         `profile "default" does not allow choosing the CPU`,
		"tok?user=alice&memory=8Gi&share_level=server": "only with share level CONNECTION or USER",
		"tok?user=alice&memroy=8Gi":                    `unknown option "memroy"`,
	} {
		if e := h.connectErr(token, nil); !strings.Contains(e.Message, want) {
			t.Errorf("%s: error %q, want %q", token, e.Message, want)
		}
	}
	if n := len(h.engines.List()); n != 3 {
		t.Fatalf("%d engines after refused connects, want 3", n)
	}
}
