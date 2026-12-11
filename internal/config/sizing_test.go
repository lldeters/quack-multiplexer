package config

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const sizingConfig = `
auth: {mode: none}
defaults: {profile: s}
profiles:
  s:
    settings: {memory_limit: 3GB, threads: "2", max_temp_directory_size: 8GiB}
    resources:
      requests: {cpu: "1", memory: 4Gi, ephemeral-storage: 1Gi}
      limits: {memory: 4Gi, ephemeral-storage: 10Gi}
    sizing:
      memory: {min: 1Gi, max: 16Gi, step: 512Mi}
      cpu: {max: "4"}
  fixed:
    resources: {limits: {memory: 4Gi}}
  memonly:
    resources: {limits: {memory: 4Gi}}
    sizing:
      shareLevels: [group]
      memory: {max: 8Gi}
  odd:
    resources: {limits: {memory: 512Mi}}
    sizing:
      memory: {max: 1000Mi}
  split:
    settings: {MAX_MEMORY: 1GiB, threads: "4"}
    resources:
      requests: {cpu: 500m, memory: 2Gi}
      limits: {cpu: "1", memory: 4Gi}
    sizing:
      memory: {max: 16Gi}
      cpu: {max: "8"}
  offgrid:
    resources: {requests: {cpu: 1500m}, limits: {memory: 4Gi}}
    sizing:
      memory: {min: 6Gi, max: 16Gi, step: 3Gi}
      cpu: {min: "2", max: "8", step: "2"}
  ratio:
    settings: {memory_limit: 1792MiB}
    resources:
      requests: {cpu: "1", memory: 1792Mi}
      limits: {cpu: "3", memory: 3584Mi}
    sizing:
      memory: {max: 16Gi}
      cpu: {max: "8", step: 100m}
  huge:
    resources: {requests: {cpu: "1"}}
    sizing:
      cpu: {max: "2000", step: "1000"}
  templated:
    resources: {limits: {memory: 4Gi}}
    podTemplate:
      spec:
        containers:
          - name: engine
            resources: {limits: {memory: 2Gi}}
    sizing:
      memory: {max: 8Gi}
`

func parseSizing(t *testing.T) *Config {
	t.Helper()
	c, err := Parse([]byte(sizingConfig))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestParseMemoryOption(t *testing.T) {
	for in, want := range map[string]int64{
		"8Gi": 8 << 30, "8GiB": 8 << 30, "8gib": 8 << 30, "8gi": 8 << 30, "8G": 8e9, "8GB": 8e9, "8g": 8e9,
		"1536Mi": 1536 << 20, "1.5Gi": 1536 << 20, "512MB": 512e6, "512m": 512e6, " 4Gi ": 4 << 30,
		"1Ti": 1 << 40, "2048KiB": 2 << 20, "1073741824": 1 << 30, "1073741824b": 1 << 30,
	} {
		q, err := ParseMemoryOption(in)
		if err != nil || q.Value() != want {
			t.Errorf("ParseMemoryOption(%q) = %d, %v; want %d", in, q.Value(), err, want)
		}
	}
	for _, in := range []string{"", "Gi", "8Xi", "-1Gi", "+1Gi", "1e3Gi", "1e3", "0", "0Gi", "8 Gi", "8.5.1Gi",
		"99999999999999999Gi", "8Gi;cpu=2", "8Pi", ".5Gi", "8GIBS"} {
		if q, err := ParseMemoryOption(in); err == nil {
			t.Errorf("ParseMemoryOption(%q) = %s, want an error", in, q.String())
		}
	}
}

func TestParseCPUOption(t *testing.T) {
	for in, want := range map[string]int64{"2": 2000, "1.5": 1500, "0.25": 250, "500m": 500, " 3 ": 3000, "0.001": 1} {
		q, err := ParseCPUOption(in)
		if err != nil || q.MilliValue() != want {
			t.Errorf("ParseCPUOption(%q) = %d, %v; want %d", in, q.MilliValue(), err, want)
		}
	}
	for _, in := range []string{"", "0", "0m", "0.0", "1.2345", "-1", "+1", "1e3", "2cores", "1.5m", "2 m",
		"12345678901234567", ".5"} {
		if q, err := ParseCPUOption(in); err == nil {
			t.Errorf("ParseCPUOption(%q) = %s, want an error", in, q.String())
		}
	}
}

func TestSizeStringRoundTrip(t *testing.T) {
	for want, s := range map[string]Size{
		"":                       {},
		"cpu=2":                  {CPUMilli: 2000},
		"cpu=1500m":              {CPUMilli: 1500},
		"memory=8Gi":             {MemoryBytes: 8 << 30},
		"memory=1536Mi":          {MemoryBytes: 1536 << 20},
		"cpu=250m,memory=7680Mi": {CPUMilli: 250, MemoryBytes: 7680 << 20},
		"cpu=1k":                 {CPUMilli: 1000000},
		"cpu=2k,memory=1Ti":      {CPUMilli: 2000000, MemoryBytes: 1 << 40},
	} {
		if got := s.String(); got != want {
			t.Errorf("%+v.String() = %q, want %q", s, got, want)
		}
		back, err := ParseSize(want)
		if err != nil || back != s {
			t.Errorf("ParseSize(%q) = %+v, %v; want %+v", want, back, err, s)
		}
	}
	for _, bad := range []string{"memory=8192Mi", "cpu=2000m", "memory=8Gi,cpu=2", "cpu=2,cpu=3", "cpu=",
		"cpu=1.5", "gpu=1", "memory=1G", "memory=1073741824", "cpu=2;memory=8Gi", "cpu=2,", ",cpu=2",
		"memory=0", "cpu=0", "cpu=1000", "cpu=1Ki"} {
		if s, err := ParseSize(bad); err == nil {
			t.Errorf("ParseSize(%q) = %+v, want an error", bad, s)
		}
	}
}

func TestResolveSize(t *testing.T) {
	c := parseSizing(t)
	type want struct {
		size   Size
		denied bool // wraps ErrSizeDenied
		syntax bool // any other error
		msg    string
	}
	for _, tc := range []struct {
		profile, level, memory, cpu string
		want                        want
	}{
		{"s", "USER", "", "", want{}},
		{"s", "USER", "8Gi", "", want{size: Size{MemoryBytes: 8 << 30}}},
		// Rounded up to the step: 8 GB are 7629 MiB, the next multiple of 512Mi is 7680Mi.
		{"s", "user", "8GB", "", want{size: Size{MemoryBytes: 7680 << 20}}},
		{"s", "CONNECTION", "16Gi", "4", want{size: Size{MemoryBytes: 16 << 30, CPUMilli: 4000}}},
		// The profile's own values share the profile's normal engine.
		{"s", "CONNECTION", "4Gi", "1", want{}},
		{"s", "USER", "4096Mi", "1000m", want{}},
		{"s", "USER", "", "1.1", want{size: Size{CPUMilli: 1250}}},
		// Below the step: the minimum defaults to the step.
		{"s", "USER", "", "0.1", want{size: Size{CPUMilli: 250}}},
		{"s", "USER", "17Gi", "", want{denied: true, msg: "memory 17Gi is above the maximum 16Gi"}},
		{"s", "USER", "99999999Ti", "", want{denied: true, msg: "above the maximum"}},
		{"s", "USER", "", "4.001", want{denied: true, msg: "cpu 4.001 is above the maximum 4"}},
		{"s", "USER", "512Mi", "", want{denied: true, msg: "memory 512Mi is below the minimum 1Gi"}},
		{"s", "GROUP", "8Gi", "", want{denied: true, msg: "only with share level CONNECTION or USER"}},
		{"s", "USER", "8Xi", "", want{syntax: true, msg: "invalid option memory"}},
		{"s", "USER", "8Gi", "two", want{syntax: true, msg: "invalid option cpu"}},
		{"fixed", "USER", "8Gi", "", want{denied: true, msg: "profiles.fixed.sizing is not set"}},
		{"memonly", "GROUP", "", "2", want{denied: true, msg: "profiles.memonly.sizing.cpu is not set"}},
		{"memonly", "USER", "5Gi", "", want{denied: true, msg: "only with share level GROUP"}},
		{"memonly", "GROUP", "5Gi", "", want{size: Size{MemoryBytes: 5 << 30}}},
		{"nope", "USER", "5Gi", "", want{denied: true, msg: "unknown profile"}},
		// 900Mi rounds up to 1Gi, past the maximum 1000Mi.
		{"odd", "USER", "900Mi", "", want{denied: true, msg: "rounded up to the step 256Mi, is above the maximum 1000Mi"}},
		{"odd", "USER", "768Mi", "", want{size: Size{MemoryBytes: 768 << 20}}},
		// The profile's own values, off the step grid and outside the range,
		// still mean its normal engine; a value next to them is rounded.
		{"offgrid", "USER", "4Gi", "1.5", want{}},
		{"offgrid", "USER", "4096Mi", "1500m", want{}},
		{"offgrid", "USER", "4.5Gi", "", want{size: Size{MemoryBytes: 6 << 30}}},
		{"offgrid", "USER", "", "1.6", want{size: Size{CPUMilli: 2000}}},
		{"huge", "USER", "", "1000", want{size: Size{CPUMilli: 1000000}}},
	} {
		name := tc.profile + "/" + tc.level + "/" + tc.memory + "/" + tc.cpu
		got, err := c.ResolveSize(tc.profile, tc.level, tc.memory, tc.cpu)
		switch {
		case tc.want.denied || tc.want.syntax:
			if err == nil {
				t.Errorf("%s: got %+v, want an error", name, got)
				continue
			}
			if errors.Is(err, ErrSizeDenied) != tc.want.denied {
				t.Errorf("%s: errors.Is(%v, ErrSizeDenied) = %v", name, err, !tc.want.denied)
			}
			if !strings.Contains(err.Error(), tc.want.msg) {
				t.Errorf("%s: error %q does not contain %q", name, err, tc.want.msg)
			}
		case err != nil || got != tc.want.size:
			t.Errorf("%s: got %+v, %v; want %+v", name, got, err, tc.want.size)
		}
	}
}

func quantity(t *testing.T, rl corev1.ResourceList, name corev1.ResourceName) string {
	t.Helper()
	q, ok := rl[name]
	if !ok {
		return ""
	}
	return q.String()
}

func TestSizedProfile(t *testing.T) {
	c := parseSizing(t)

	// Memory: limit and request (equal in s) follow, memory_limit keeps its
	// share, the spill space doubles and the disk keeps 2Gi of headroom.
	p, err := c.SizedProfile("s", Size{MemoryBytes: 8 << 30})
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct{ got, want string }{
		{quantity(t, p.Resources.Limits, corev1.ResourceMemory), "8Gi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceMemory), "8Gi"},
		{quantity(t, p.Resources.Limits, corev1.ResourceEphemeralStorage), "18Gi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceEphemeralStorage), "1Gi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceCPU), "1"},
		{quantity(t, p.Resources.Limits, corev1.ResourceCPU), ""},
		// 2 * 3 GB = 5722.05 MiB, rounded up.
		{p.Settings["memory_limit"], "5723MiB"},
		{p.Settings["max_temp_directory_size"], "16384MiB"},
		{p.Settings["threads"], "2"},
	} {
		if check.got != check.want {
			t.Errorf("s memory=8Gi: got %q, want %q", check.got, check.want)
		}
	}
	if p.Sizing != nil {
		t.Error("a sized profile must not carry sizing")
	}
	// The configuration stays untouched.
	orig := c.Profiles["s"]
	if orig.Settings["memory_limit"] != "3GB" || quantity(t, orig.Resources.Limits, corev1.ResourceMemory) != "4Gi" ||
		orig.Sizing == nil {
		t.Errorf("SizedProfile changed the configured profile: %+v", orig)
	}

	// CPU: the request follows, threads scale; without a CPU limit none
	// appears.
	p, err = c.SizedProfile("s", Size{CPUMilli: 2000})
	if err != nil {
		t.Fatal(err)
	}
	if got := quantity(t, p.Resources.Requests, corev1.ResourceCPU); got != "2" {
		t.Errorf("cpu request %q", got)
	}
	if got := quantity(t, p.Resources.Limits, corev1.ResourceCPU); got != "" {
		t.Errorf("cpu limit %q, want none", got)
	}
	if p.Settings["threads"] != "4" || p.Settings["memory_limit"] != "3GB" {
		t.Errorf("settings %v", p.Settings)
	}
	p, err = c.SizedProfile("s", Size{CPUMilli: 250})
	if err != nil {
		t.Fatal(err)
	}
	if p.Settings["threads"] != "1" {
		t.Errorf("threads %q, want at least 1", p.Settings["threads"])
	}

	// Request below the limit keeps its ratio; a CPU limit keeps its ratio
	// to the request; another spelling of memory_limit scales, too.
	p, err = c.SizedProfile("split", Size{MemoryBytes: 8 << 30, CPUMilli: 2000})
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct{ got, want string }{
		{quantity(t, p.Resources.Limits, corev1.ResourceMemory), "8Gi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceMemory), "4Gi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceCPU), "2"},
		{quantity(t, p.Resources.Limits, corev1.ResourceCPU), "4"},
		{p.Settings["MAX_MEMORY"], "2048MiB"},
		{p.Settings["threads"], "16"},
	} {
		if check.got != check.want {
			t.Errorf("split: got %q, want %q", check.got, check.want)
		}
	}

	// The engine container of the pod template wins over resources, as in
	// the rendered pod.
	p, err = c.SizedProfile("templated", Size{MemoryBytes: 4 << 30})
	if err != nil {
		t.Fatal(err)
	}
	if got := quantity(t, p.PodTemplate.Spec.Containers[0].Resources.Limits, corev1.ResourceMemory); got != "4Gi" {
		t.Errorf("template limit %q, want 4Gi", got)
	}
	if got := quantity(t, c.Profiles["templated"].PodTemplate.Spec.Containers[0].Resources.Limits, corev1.ResourceMemory); got != "2Gi" {
		t.Errorf("the configured template changed: %q", got)
	}

	// The zero size is the profile itself.
	if p, err := c.SizedProfile("s", Size{}); err != nil || p.Sizing == nil {
		t.Errorf("zero size: %+v, %v", p.Sizing, err)
	}
	// Sizes the profile does not allow (any more) fail.
	for _, sz := range []Size{
		{MemoryBytes: 32 << 30}, {MemoryBytes: 512 << 20}, {MemoryBytes: (8 << 30) + (256 << 20)}, {CPUMilli: 4250},
		{CPUMilli: 1100},
	} {
		if _, err := c.SizedProfile("s", sz); !errors.Is(err, ErrSizeDenied) {
			t.Errorf("SizedProfile(s, %s) = %v, want ErrSizeDenied", sz, err)
		}
	}
	if _, err := c.SizedProfile("fixed", Size{MemoryBytes: 8 << 30}); !errors.Is(err, ErrSizeDenied) {
		t.Errorf("fixed: %v", err)
	}
	if _, err := c.SizedProfile("memonly", Size{CPUMilli: 2000}); !errors.Is(err, ErrSizeDenied) {
		t.Errorf("memonly cpu: %v", err)
	}
	if _, err := c.SizedProfile("nope", Size{MemoryBytes: 8 << 30}); err == nil {
		t.Error("unknown profile accepted")
	}
}

func TestSizeBounds(t *testing.T) {
	c := parseSizing(t)
	for name, want := range map[string][2]Size{
		"s":       {{MemoryBytes: 1 << 30, CPUMilli: 250}, {MemoryBytes: 16 << 30, CPUMilli: 4000}},
		"odd":     {{MemoryBytes: 256 << 20}, {MemoryBytes: 768 << 20}},
		"memonly": {{MemoryBytes: 256 << 20}, {MemoryBytes: 8 << 30}},
		"fixed":   {{}, {}},
	} {
		lo, hi := c.Profiles[name].SizeBounds()
		if lo != want[0] || hi != want[1] {
			t.Errorf("%s: SizeBounds = %s, %s; want %s, %s", name, lo, hi, want[0], want[1])
		}
		if !lo.IsZero() {
			if _, err := c.SizedProfile(name, lo); err != nil {
				t.Errorf("%s: smallest size %s: %v", name, lo, err)
			}
			if _, err := c.SizedProfile(name, hi); err != nil {
				t.Errorf("%s: largest size %s: %v", name, hi, err)
			}
		}
	}
}

func TestSizingValidation(t *testing.T) {
	for _, tc := range []struct{ cfg, want string }{
		{`
provider: {type: static, static: {engines: [{name: e, url: "http://e:9494", shareLevel: SERVER, profile: p}]}}
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi}}`, "profiles.p.sizing needs a provider that launches engines"},
		{`
profiles:
  p:
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence: {size: 1Gi}
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi}}`, "profiles.p.sizing cannot be combined with persistence"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {shareLevels: [USER]}`, "profiles.p.sizing needs memory or cpu"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {shareLevels: [EVERYONE], memory: {max: 8Gi}}`, `profiles.p.sizing.shareLevels: unknown share level "EVERYONE"`},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {min: 1Gi}}`, "profiles.p.sizing.memory.max is required"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi, min: -1Gi}}`, "profiles.p.sizing.memory.min must be positive"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi, step: 1G}}`, "profiles.p.sizing.memory.step must be a multiple of 1Mi"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi, min: 16Gi}}`, "profiles.p.sizing.memory.min must not be above max"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {min: 1200Mi, max: 1500Mi, step: 1Gi}}`, "profiles.p.sizing.memory allows no size: no multiple of the step"},
		{`
profiles:
  p:
    resources: {requests: {cpu: "1"}}
    sizing: {cpu: {min: 1100m, max: 1900m, step: "1"}}`, "profiles.p.sizing.cpu allows no size"},
		{`
profiles:
  p:
    resources: {limits: {cpu: "1"}}
    sizing: {memory: {max: 8Gi}}`, "profiles.p.sizing.memory needs a memory limit or request"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {cpu: {max: "4"}}`, "profiles.p.sizing.cpu needs a CPU request or limit"},
		{`
profiles:
  p:
    resources: {limits: {memory: 4Gi}}
    sizing: {cpu: {max: 0}}`, "profiles.p.sizing.cpu.max is required and must be positive"},
		{`
overrides:
  - users: [alice]
    defaults: {memory: lots}
profiles:
  p: {}`, `invalid option memory "lots"`},
		{`
overrides:
  - users: [alice]
    defaults: {cpu: "1.23456"}
profiles:
  p: {}`, `invalid option cpu "1.23456"`},
	} {
		_, err := Parse([]byte("auth: {mode: none}\ndefaults: {profile: p}\n" + tc.cfg))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("config\n%s\nerror %v, want %q", tc.cfg, err, tc.want)
		}
	}
}

func TestSizingInheritance(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
defaults: {profile: a}
profileDefaults:
  resources: {limits: {memory: 4Gi}}
  sizing: {memory: {max: 8Gi}}
profiles:
  a: {}
  b:
    sizing: null
  c:
    extends: a
    sizing: {memory: {max: 16Gi}}
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Profiles["a"].Sizing == nil || c.Profiles["b"].Sizing != nil {
		t.Errorf("a: %+v, b: %+v", c.Profiles["a"].Sizing, c.Profiles["b"].Sizing)
	}
	if got := c.Profiles["c"].Sizing.Memory.Max.String(); got != "16Gi" {
		t.Errorf("c: max %s", got)
	}
	if _, err := c.ResolveSize("b", "USER", "8Gi", ""); !errors.Is(err, ErrSizeDenied) {
		t.Errorf("b: %v", err)
	}
}

func TestSizingWarnings(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
defaults: {profile: fine}
profiles:
  percent:
    settings: {memory_limit: 75%}
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {max: 8Gi}}
  tight:
    settings: {memory_limit: 3.9GB}
    resources: {limits: {memory: 4Gi}}
    sizing: {memory: {min: 2Gi, max: 16Gi}}
  fine:
    settings: {memory_limit: 3GB, threads: "2", max_temp_directory_size: 8GiB}
    resources:
      requests: {cpu: "1", memory: 4Gi, ephemeral-storage: 1Gi}
      limits: {memory: 4Gi, ephemeral-storage: 10Gi}
    sizing: {memory: {max: 64Gi}, cpu: {max: "16"}}
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		`profiles.percent.settings.memory_limit "75%" is not a size in bytes`,
		"profiles.tight (size memory=2Gi).settings.memory_limit",
		"profiles.tight (size memory=16Gi).settings.memory_limit",
	} {
		if !strings.Contains(w, want) {
			t.Errorf("warnings lack %q:\n%s", want, w)
		}
	}
	if strings.Contains(w, "profiles.fine") {
		t.Errorf("unexpected warning for fine:\n%s", w)
	}
}

func TestSizedQuantitiesAreCanonical(t *testing.T) {
	// The memory in a size is always whole MiB (the step is a multiple of
	// 1Mi), so that the key holds binary units only.
	q := resource.MustParse("7680Mi")
	if s := (Size{MemoryBytes: q.Value()}).String(); s != "memory=7680Mi" {
		t.Errorf("got %q", s)
	}
}

// Scaled quantities keep their exact share: integer arithmetic, no float
// rounding up by one unit.
func TestSizedProfileExactRatios(t *testing.T) {
	c := parseSizing(t)
	p, err := c.SizedProfile("ratio", Size{MemoryBytes: 7424 << 20, CPUMilli: 1100})
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct{ got, want string }{
		{quantity(t, p.Resources.Limits, corev1.ResourceMemory), "7424Mi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceMemory), "3712Mi"},
		{quantity(t, p.Resources.Requests, corev1.ResourceCPU), "1100m"},
		{quantity(t, p.Resources.Limits, corev1.ResourceCPU), "3300m"},
		{p.Settings["memory_limit"], "3712MiB"},
	} {
		if check.got != check.want {
			t.Errorf("got %s, want %s", check.got, check.want)
		}
	}
}

func TestSizeDefaultWarnings(t *testing.T) {
	c, err := Parse([]byte(sizingConfig + `
overrides:
  - users: [carol]
    defaults: {memory: 64Gi, cpu: "2"}
  - users: [dave]
    defaults: {memory: 8Gi, cpu: "9999"}
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		`overrides[0].defaults.memory "64Gi" fits no profile's sizing`,
		`overrides[1].defaults.cpu "9999" fits no profile's sizing`,
	} {
		if !strings.Contains(w, want) {
			t.Errorf("warnings lack %q:\n%s", want, w)
		}
	}
	for _, unwanted := range []string{"overrides[0].defaults.cpu", "overrides[1].defaults.memory"} {
		if strings.Contains(w, unwanted) {
			t.Errorf("unexpected warning %q:\n%s", unwanted, w)
		}
	}
}
