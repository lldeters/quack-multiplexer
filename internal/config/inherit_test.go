package config

import (
	"fmt"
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

// The implicit profile "default", which exists when the file defines none,
// inherits profileDefaults too.
func TestProfileDefaultsReachTheImplicitProfile(t *testing.T) {
	for name, profiles := range map[string]string{
		"no profiles":    "",
		"empty profiles": "profiles: {}\n",
		"null profiles":  "profiles: null\n",
		"all removed":    "profiles: {default: null}\n",
	} {
		c, err := Parse([]byte("auth: {mode: none}\nprofileDefaults: {image: reg/x:1, serviceAccountName: sa}\n" + profiles))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		p, ok := c.Profiles[DefaultProfileName]
		if len(c.Profiles) != 1 || !ok || p.Image != "reg/x:1" || p.ServiceAccountName != "sa" {
			t.Errorf("%s: profiles %v, default %+v: want only default with the values of profileDefaults", name, slices.Collect(maps.Keys(c.Profiles)), p)
		}
	}
}

// extends is read as the typed decoding reads it: a number names a profile
// too, and so does a key in another case.
func TestExtendsAsTheTypedDecodingReadsIt(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
defaults: {profile: big}
profiles:
  "8": {description: eight, settings: {threads: "8"}, maxEngines: 2}
  big: {extends: 8}
  other: {Extends: "8"}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"big", "other"} {
		p := c.Profiles[name]
		if p.Extends != "8" || p.Description != "eight" || p.Settings["threads"] != "8" || p.MaxEngines != 2 {
			t.Errorf("%s: extends %q, description %q, settings %v, maxEngines %d: want the values of profile 8",
				name, p.Extends, p.Description, p.Settings, p.MaxEngines)
		}
	}
	for _, cfg := range []string{"big: {extends: 9}", "big: {Extends: missing}"} {
		_, err := Parse([]byte("auth: {mode: none}\nprofiles:\n  " + cfg + "\n"))
		if err == nil || !strings.Contains(err.Error(), "is not defined") {
			t.Errorf("%s: got %v, want an undefined parent", cfg, err)
		}
	}
}

// A profile's own values win whatever the case of their keys, which the
// typed decoding ignores; two keys for one field are an error.
func TestProfileKeysInAnotherCase(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
profileDefaults: {image: reg/defaults:1, settings: {threads: "1"}, resources: {limits: {memory: 1Gi}}}
Profiles:
  default:
    Image: reg/own:2
    Settings: {threads: "8"}
    Resources: {Limits: {cpu: "2"}}
`))
	if err != nil {
		t.Fatal(err)
	}
	p := c.Profiles["default"]
	if p.Image != "reg/own:2" || p.Settings["threads"] != "8" {
		t.Errorf("image %q, settings %v: the profile's own values must win", p.Image, p.Settings)
	}
	if got := p.Resources.Limits; got.Memory().String() != "1Gi" || got.Cpu().String() != "2" {
		t.Errorf("limits %v: want memory 1Gi (inherited) and cpu 2 (own)", got)
	}
	_, err = Parse([]byte("auth: {mode: none}\nprofiles:\n  default: {image: a, Image: b}\n"))
	if err == nil || !strings.Contains(err.Error(), "both set the field \"image\"") {
		t.Errorf("two keys for one field: got %v", err)
	}
}

// The limits of a profile apply to the profiles that inherit them, as one
// budget; a profile that sets a limit itself, or removes it, has its own.
func TestProfileLimitScope(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
defaults: {profile: plain}
profiles:
  l: {maxEngines: 8, maxEnginesPerUser: 2}
  large: {extends: l}
  later: {extends: large}
  own: {extends: l, maxEnginesPerUser: 1}
  open: {extends: l, maxEngines: null}
  plain: {}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		profile         string
		engines, user   string
		maxEngines, max int
	}{
		{"l", "l", "l", 8, 2},
		{"large", "l", "l", 8, 2},
		{"later", "l", "l", 8, 2},
		{"own", "l", "own", 8, 1},
		{"open", "open", "l", 0, 2},
		{"plain", "plain", "plain", 0, 0},
		{"unknown", "unknown", "unknown", 0, 0},
	} {
		p := c.Profiles[tc.profile]
		if got := c.ProfileLimitScope(tc.profile, false); got != tc.engines || p.MaxEngines != tc.maxEngines {
			t.Errorf("%s: maxEngines %d of %q, want %d of %q", tc.profile, p.MaxEngines, got, tc.maxEngines, tc.engines)
		}
		if got := c.ProfileLimitScope(tc.profile, true); got != tc.user || p.MaxEnginesPerUser != tc.max {
			t.Errorf("%s: maxEnginesPerUser %d of %q, want %d of %q", tc.profile, p.MaxEnginesPerUser, got, tc.max, tc.user)
		}
	}
	_, err = Parse([]byte("auth: {mode: none}\nprofileDefaults: {maxEngines: 4}\n"))
	if err == nil || !strings.Contains(err.Error(), "profileDefaults.maxEngines and maxEnginesPerUser are not allowed") {
		t.Errorf("maxEngines in profileDefaults: got %v", err)
	}
}

func TestResetOnIdleValidation(t *testing.T) {
	base := `
auth: {mode: none}
provider:
  type: %s
  static:
    engines:
      - {name: e, url: "http://e:9494", token: t, shareLevel: USER}
defaults: {profile: lake}
profiles:
  lake:
    resetOnIdle: true
    allowedShareLevels: [%s]
`
	c, err := Parse([]byte(fmt.Sprintf(base, "kubernetes", "USER, CONNECTION")))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Profiles["lake"].ResetOnIdle {
		t.Fatal("resetOnIdle not read")
	}
	for _, w := range c.Warnings() {
		if strings.Contains(w, "resetOnIdle") {
			t.Fatalf("unexpected warning: %s", w)
		}
	}
	if c, err = Parse([]byte(fmt.Sprintf(base, "kubernetes", "CONNECTION"))); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(c.Warnings(), func(w string) bool { return strings.Contains(w, "profiles.lake.resetOnIdle has no effect") }) {
		t.Fatalf("no warning for a CONNECTION-only profile: %q", c.Warnings())
	}
	if _, err := Parse([]byte(fmt.Sprintf(base, "static", "USER"))); err == nil ||
		!strings.Contains(err.Error(), "profiles.lake.resetOnIdle needs a provider that launches engines") {
		t.Fatalf("static provider: %v", err)
	}
	// What the post-start SQL attaches may run after the gateway listed the
	// engine's databases.
	withPostStart := fmt.Sprintf(base, "kubernetes", "USER") + "    postStartSQL: \"ATTACH 's3://b/ref.duckdb' AS ref (READ_ONLY);\"\n"
	if c, err = Parse([]byte(withPostStart)); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(c.Warnings(), func(w string) bool { return strings.Contains(w, "profiles.lake.postStartSQL attaches or detaches") }) {
		t.Fatalf("no warning for ATTACH in the post-start SQL: %q", c.Warnings())
	}
	hardening := fmt.Sprintf(base, "kubernetes", "USER") + "    postStartSQL: \"SET GLOBAL enable_external_access = false;\"\n"
	if c, err = Parse([]byte(hardening)); err != nil {
		t.Fatal(err)
	}
	for _, w := range c.Warnings() {
		if strings.Contains(w, "postStartSQL") {
			t.Fatalf("unexpected warning for a hardening post-start SQL: %s", w)
		}
	}
}
