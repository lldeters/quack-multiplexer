package config

import (
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const inheritYAML = `
auth: {mode: none}
defaults: {profile: s}
profileDefaults:
  image: registry.example/duckdb-engine:1
  serviceAccountName: engines
  labels: {team: data, tier: engine}
  settings: {preserve_insertion_order: "false"}
  env:
    - {name: A, value: "1"}
  resources:
    limits: {cpu: "2"}
profiles:
  s:
    description: small
    settings: {memory_limit: 3GB, threads: "2"}
    resources:
      requests: {cpu: "1", memory: 4Gi}
      limits: {cpu: null, memory: 4Gi}
  l:
    extends: s
    description: large
    allowedShareLevels: [USER, CONNECTION]
    labels: {tier: big}
    settings: {memory_limit: 12GB, threads: "4"}
    resources:
      requests: {cpu: "4", memory: 16Gi}
      limits: {memory: 16Gi}
  large:
    extends: l
    env: []
  bare:
    image: registry.example/other:2
    labels: null
`

func TestProfileInheritance(t *testing.T) {
	c, err := Parse([]byte(inheritYAML))
	if err != nil {
		t.Fatal(err)
	}
	s, l, large, bare := c.Profiles["s"], c.Profiles["l"], c.Profiles["large"], c.Profiles["bare"]

	// profileDefaults reaches every profile; the profile's own values win.
	for name, p := range map[string]Profile{"s": s, "l": l, "large": large} {
		if p.Image != "registry.example/duckdb-engine:1" || p.ServiceAccountName != "engines" {
			t.Errorf("%s: image %q, serviceAccountName %q: not inherited from profileDefaults", name, p.Image, p.ServiceAccountName)
		}
	}
	if bare.Image != "registry.example/other:2" || bare.ServiceAccountName != "engines" {
		t.Errorf("bare: image %q, serviceAccountName %q", bare.Image, bare.ServiceAccountName)
	}

	// Maps are merged key by key, across the whole chain.
	if want := map[string]string{"preserve_insertion_order": "false", "memory_limit": "3GB", "threads": "2"}; !maps.Equal(s.Settings, want) {
		t.Errorf("s.settings = %v, want %v", s.Settings, want)
	}
	if want := map[string]string{"preserve_insertion_order": "false", "memory_limit": "12GB", "threads": "4"}; !maps.Equal(large.Settings, want) {
		t.Errorf("large.settings = %v, want %v", large.Settings, want)
	}
	if want := map[string]string{"team": "data", "tier": "big"}; !maps.Equal(l.Labels, want) || !maps.Equal(large.Labels, want) {
		t.Errorf("labels of l %v and large %v, want %v", l.Labels, large.Labels, want)
	}
	// null removes an inherited value.
	if bare.Labels != nil {
		t.Errorf("bare.labels = %v, want none (null removes profileDefaults.labels)", bare.Labels)
	}
	if _, ok := s.Resources.Limits[corev1.ResourceCPU]; ok {
		t.Errorf("s keeps the inherited CPU limit despite cpu: null: %v", s.Resources.Limits)
	}
	// l inherits from s, which removed the CPU limit of profileDefaults.
	if _, ok := l.Resources.Limits[corev1.ResourceCPU]; ok {
		t.Errorf("l has a CPU limit, but its parent s removed it: %v", l.Resources.Limits)
	}
	if got := large.Resources.Requests[corev1.ResourceMemory]; got.Cmp(resource.MustParse("16Gi")) != 0 {
		t.Errorf("large requests.memory = %s, want 16Gi from l", got.String())
	}
	// bare inherits the CPU limit of profileDefaults.
	if got := bare.Resources.Limits[corev1.ResourceCPU]; got.Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("bare limits.cpu = %s, want 2 from profileDefaults", got.String())
	}

	// Lists replace the inherited ones, also with an empty list.
	if len(s.Env) != 1 || s.Env[0].Name != "A" || len(large.Env) != 0 {
		t.Errorf("env of s %v and large %v", s.Env, large.Env)
	}
	if !slices.Equal(large.AllowedShareLevels, []string{"USER", "CONNECTION"}) {
		t.Errorf("large.allowedShareLevels = %v, want those of l", large.AllowedShareLevels)
	}
	// Scalars come from the nearest profile; extends names the own parent.
	if l.Description != "large" || large.Description != "large" || s.Description != "small" {
		t.Errorf("descriptions s %q, l %q, large %q", s.Description, l.Description, large.Description)
	}
	if s.Extends != "" || l.Extends != "s" || large.Extends != "l" {
		t.Errorf("extends of s %q, l %q, large %q", s.Extends, l.Extends, large.Extends)
	}
	// Defaults of ApplyDefaults still apply to resolved profiles.
	if large.Database != ":memory:" || large.Pool.Size != 1 {
		t.Errorf("large: database %q, pool.size %d", large.Database, large.Pool.Size)
	}
}

func TestProfileNullRemovesTheProfile(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
profiles:
  default: {}
  large: null
`))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Profiles["large"]; ok || len(c.Profiles) != 1 {
		t.Errorf("profiles = %v, want only default", slices.Sorted(maps.Keys(c.Profiles)))
	}
}

func TestProfileInheritanceErrors(t *testing.T) {
	for _, tc := range []struct{ name, yaml, want string }{
		{"unknown parent", `
profiles:
  default: {extends: missing}`, `profiles.default.extends: profile "missing" is not defined`},
		{"removed parent", `
profiles:
  default: {extends: large}
  large: null`, `profiles.default.extends: profile "large" is not defined`},
		{"cycle", `
profiles:
  default: {extends: a}
  a: {extends: b}
  b: {extends: a}`, `the profiles a -> b -> a extend each other in a cycle`},
		{"self", `
profiles:
  default: {extends: default}`, `the profiles default -> default extend each other in a cycle`},
		{"extends in profileDefaults", `
profileDefaults: {extends: default}
profiles:
  default: {}`, `profileDefaults.extends is not allowed`},
		{"unknown field in profileDefaults", `
profileDefaults: {imag: x}
profiles:
  default: {}`, `unknown field "imag"`},
		{"unknown field in a parent", `
profiles:
  default: {extends: base}
  base: {cpu: 1}`, `unknown field "cpu"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte("auth: {mode: none}\n" + tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

// Without profileDefaults and extends, the profiles are what they were
// before inheritance existed, apart from null, which removes a value.
func TestProfilesWithoutInheritance(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
profiles:
  default:
    settings: {threads: "2"}
    resources:
      requests: {cpu: 500m}
      limits: {cpu: null, memory: 1Gi}
`))
	if err != nil {
		t.Fatal(err)
	}
	p := c.Profiles["default"]
	if p.Settings["threads"] != "2" || p.Extends != "" {
		t.Errorf("profile = %+v", p)
	}
	if _, ok := p.Resources.Limits[corev1.ResourceCPU]; ok {
		t.Errorf("cpu: null left a CPU limit of %v (the API server would reject a limit of 0 below the request)", p.Resources.Limits)
	}
}
