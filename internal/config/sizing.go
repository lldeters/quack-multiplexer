package config

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// SizingConfig lets clients choose the size of their engine per session,
// with the token options memory and cpu (or the headers X-Quackmux-Memory
// and X-Quackmux-Cpu). Without them a session gets the profile as
// configured. Every size is an engine of its own: sessions share an engine
// only if they asked for the same size (Size is part of the engine key).
//
// The profile stays the template: a requested memory scales the profile's
// memory request and limit, DuckDB's memory_limit, max_temp_directory_size
// and the ephemeral-storage limit by the same factor (SizedProfile), a
// requested CPU scales the CPU request and limit and threads. The operator
// sets only the bounds.
type SizingConfig struct {
	// ShareLevels lists the share levels whose sessions may choose a size
	// (default CONNECTION and USER: an engine that a group or all users
	// share keeps the size the operator gave it).
	ShareLevels []string `json:"shareLevels,omitempty"`
	// Memory bounds the memory a session may request (the memory limit of
	// the engine container, or its request if the profile has no limit).
	// Unset: clients cannot choose the memory.
	Memory *SizeRange `json:"memory,omitempty"`
	// CPU bounds the CPU a session may request (the CPU request of the
	// engine container, or its limit if the profile has no request).
	// Unset: clients cannot choose the CPU.
	CPU *SizeRange `json:"cpu,omitempty"`
}

// SizeRange bounds one dimension of a size. Requests are rounded up to a
// multiple of Step and must then lie between Min and Max.
type SizeRange struct {
	// Min defaults to Step.
	Min *resource.Quantity `json:"min,omitempty"`
	// Max is required.
	Max *resource.Quantity `json:"max,omitempty"`
	// Step defaults to DefaultMemoryStep or DefaultCPUStep. Coarse steps keep
	// the number of distinct engines (and sizes) small.
	Step *resource.Quantity `json:"step,omitempty"`
}

// Defaults of SizeRange.Step.
var (
	DefaultMemoryStep = resource.MustParse("256Mi")
	DefaultCPUStep    = resource.MustParse("250m")
)

// DefaultSizingShareLevels are the share levels that may choose a size when
// sizing.shareLevels is unset.
var DefaultSizingShareLevels = []string{"CONNECTION", "USER"}

// Size is the engine size a session asked for. A zero dimension means the
// profile's own value.
type Size struct {
	// MemoryBytes replaces the memory limit (or request) of the profile.
	MemoryBytes int64
	// CPUMilli replaces the CPU request (or limit) of the profile.
	CPUMilli int64
}

// IsZero reports whether the size asks for nothing (the profile as is).
func (s Size) IsZero() bool { return s.MemoryBytes == 0 && s.CPUMilli == 0 }

// String renders the size canonically, e.g. "cpu=2,memory=8Gi" ("" for the
// zero size). The engine key carries this form (engine.Key.Size): equal
// sizes give equal strings.
func (s Size) String() string {
	var parts []string
	if s.CPUMilli != 0 {
		parts = append(parts, "cpu="+resource.NewMilliQuantity(s.CPUMilli, resource.DecimalSI).String())
	}
	if s.MemoryBytes != 0 {
		parts = append(parts, "memory="+resource.NewQuantity(s.MemoryBytes, resource.BinarySI).String())
	}
	return strings.Join(parts, ",")
}

// sizeStringRE is the syntax of Size.String: dimensions in alphabetical
// order, each at most once.
var sizeStringRE = regexp.MustCompile(`^(?:cpu=[0-9]+(?:m|k|M|G|T|P|E)?(?:,memory=[0-9]+(?:Ki|Mi|Gi|Ti|Pi|Ei)?)?|memory=[0-9]+(?:Ki|Mi|Gi|Ti|Pi|Ei)?)$`)

// ParseSize parses the output of Size.String. It is strict: the engine key
// of a running engine must map back to exactly one size.
func ParseSize(s string) (Size, error) {
	var out Size
	if s == "" {
		return out, nil
	}
	if !sizeStringRE.MatchString(s) {
		return out, fmt.Errorf("invalid engine size %q", s)
	}
	for _, part := range strings.Split(s, ",") {
		name, val, _ := strings.Cut(part, "=")
		q, err := resource.ParseQuantity(val)
		if err != nil {
			return Size{}, fmt.Errorf("invalid engine size %q: %v", s, err)
		}
		switch name {
		case "cpu":
			out.CPUMilli = q.MilliValue()
		case "memory":
			out.MemoryBytes = q.Value()
		}
	}
	if out.String() != s {
		return Size{}, fmt.Errorf("engine size %q is not in canonical form (%q)", s, out.String())
	}
	return out, nil
}

// maxOptionLength bounds the length of a size option: long numbers would
// only overflow.
const maxOptionLength = 16

// memoryOptionRE matches the memory a client may request: a number and a
// unit. Kubernetes units (Ki, Mi, Gi, Ti binary; k, M, G, T decimal) and
// the DuckDB spellings (KiB, MiB, GiB, TiB binary; KB, MB, GB, TB decimal)
// are accepted, the unit case-insensitively. A plain number is bytes.
var memoryOptionRE = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)([a-zA-Z]*)$`)

// memoryUnits maps the lower-cased units of memoryOptionRE to Kubernetes
// suffixes. "m" is mega (as in DuckDB), never Kubernetes' milli.
var memoryUnits = map[string]string{
	"": "", "b": "",
	"k": "k", "kb": "k", "m": "M", "mb": "M", "g": "G", "gb": "G", "t": "T", "tb": "T",
	"ki": "Ki", "kib": "Ki", "mi": "Mi", "mib": "Mi", "gi": "Gi", "gib": "Gi", "ti": "Ti", "tib": "Ti",
}

// ParseMemoryOption parses the memory option of a client, e.g. 8Gi, 8GiB,
// 8G, 8GB, 1536Mi or 1.5Gi, into bytes.
func ParseMemoryOption(s string) (resource.Quantity, error) {
	s = strings.TrimSpace(s)
	bad := fmt.Errorf("invalid option memory %q: use a size such as 8Gi, 8GiB, 1536Mi or 8G", s)
	if len(s) > maxOptionLength {
		return resource.Quantity{}, bad
	}
	m := memoryOptionRE.FindStringSubmatch(s)
	if m == nil {
		return resource.Quantity{}, bad
	}
	unit, ok := memoryUnits[strings.ToLower(m[2])]
	if !ok {
		return resource.Quantity{}, bad
	}
	q, err := resource.ParseQuantity(m[1] + unit)
	if err != nil || q.Sign() <= 0 {
		return resource.Quantity{}, bad
	}
	return q, nil
}

// cpuOptionRE matches the CPU a client may request: cores with up to three
// decimals (2, 1.5, 0.25) or millicores (1500m).
var cpuOptionRE = regexp.MustCompile(`^(?:[0-9]+(?:\.[0-9]{1,3})?|[0-9]+m)$`)

// ParseCPUOption parses the cpu option of a client, e.g. 2, 1.5 or 500m.
func ParseCPUOption(s string) (resource.Quantity, error) {
	s = strings.TrimSpace(s)
	bad := fmt.Errorf("invalid option cpu %q: use cores such as 2 or 1.5, or millicores such as 500m", s)
	if len(s) > maxOptionLength || !cpuOptionRE.MatchString(s) {
		return resource.Quantity{}, bad
	}
	q, err := resource.ParseQuantity(s)
	if err != nil || q.Sign() <= 0 {
		return resource.Quantity{}, bad
	}
	return q, nil
}

// ErrSizeDenied marks a size request that the profile's sizing does not
// allow; the message is safe to show to clients.
var ErrSizeDenied = errors.New("size not allowed")

// ResolveSize turns the size options of a client (empty strings for none)
// into the size of the engine on profile name for share level level.
// Values are rounded up to the range's step; a value equal to the profile's
// own becomes zero, so that the session shares the profile's normal engine.
// Errors about the options' syntax wrap neither ErrSizeDenied nor anything
// else; errors about bounds wrap ErrSizeDenied.
func (c *Config) ResolveSize(name, level, memory, cpu string) (Size, error) {
	if memory == "" && cpu == "" {
		return Size{}, nil
	}
	var memQ, cpuQ resource.Quantity
	var err error
	if memory != "" {
		if memQ, err = ParseMemoryOption(memory); err != nil {
			return Size{}, err
		}
	}
	if cpu != "" {
		if cpuQ, err = ParseCPUOption(cpu); err != nil {
			return Size{}, err
		}
	}
	p, ok := c.Profiles[name]
	if !ok {
		return Size{}, fmt.Errorf("%w: unknown profile %q", ErrSizeDenied, name)
	}
	sz := p.Sizing
	denied := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrSizeDenied}, args...)...)
	}
	if sz == nil {
		return Size{}, denied("profile %q does not allow choosing the engine size (profiles.%s.sizing is not set)", name, name)
	}
	levels := sz.ShareLevels
	if len(levels) == 0 {
		levels = DefaultSizingShareLevels
	}
	if !containsFold(levels, level) {
		return Size{}, denied("profile %q allows choosing the engine size only with share level %s", name,
			strings.Join(upper(levels), " or "))
	}
	var out Size
	if memory != "" {
		if sz.Memory == nil {
			return Size{}, denied("profile %q does not allow choosing the memory (profiles.%s.sizing.memory is not set)", name, name)
		}
		// Exactly the profile's own memory is its normal engine, also when
		// the profile's value is off the step grid or outside the range.
		if def, ok := primaryMemory(p); !ok || memQ.Cmp(*resource.NewQuantity(def, resource.BinarySI)) != 0 {
			v, err := sz.Memory.round(memQ, DefaultMemoryStep, false, "memory", name)
			if err != nil {
				return Size{}, err
			}
			if !ok || v != def {
				out.MemoryBytes = v
			}
		}
	}
	if cpu != "" {
		if sz.CPU == nil {
			return Size{}, denied("profile %q does not allow choosing the CPU (profiles.%s.sizing.cpu is not set)", name, name)
		}
		if def, ok := primaryCPU(p); !ok || cpuQ.Cmp(*resource.NewMilliQuantity(def, resource.DecimalSI)) != 0 {
			v, err := sz.CPU.round(cpuQ, DefaultCPUStep, true, "cpu", name)
			if err != nil {
				return Size{}, err
			}
			if !ok || v != def {
				out.CPUMilli = v
			}
		}
	}
	return out, nil
}

// round rounds q up to a multiple of the step and checks the bounds; milli
// selects millicores (CPU) instead of bytes. The comparison with Max comes
// first, on quantities, so that huge requests cannot overflow.
func (r SizeRange) round(q resource.Quantity, defStep resource.Quantity, milli bool, dim, profile string) (int64, error) {
	format := func(v int64) string {
		if milli {
			return resource.NewMilliQuantity(v, resource.DecimalSI).String()
		}
		return resource.NewQuantity(v, resource.BinarySI).String()
	}
	value := func(q resource.Quantity) int64 {
		if milli {
			return q.MilliValue()
		}
		return q.Value()
	}
	if r.Max == nil {
		return 0, fmt.Errorf("%w: profile %q has no maximum for %s", ErrSizeDenied, profile, dim)
	}
	if q.Cmp(*r.Max) > 0 {
		return 0, fmt.Errorf("%w: %s %s is above the maximum %s of profile %q", ErrSizeDenied, dim, q.String(),
			format(value(*r.Max)), profile)
	}
	step := value(r.stepOr(defStep))
	v := value(q)
	if rem := v % step; rem != 0 {
		v += step - rem
	}
	lo, hi := r.bounds(defStep, milli)
	if v > hi {
		// Rounded up past the maximum: the maximum is not a multiple of the
		// step, and the request lies between its last multiple and it.
		return 0, fmt.Errorf("%w: %s %s, rounded up to the step %s, is above the maximum %s of profile %q",
			ErrSizeDenied, dim, q.String(), format(step), format(hi), profile)
	}
	if v < lo {
		return 0, fmt.Errorf("%w: %s %s is below the minimum %s of profile %q", ErrSizeDenied, dim, q.String(),
			format(lo), profile)
	}
	return v, nil
}

func (r SizeRange) stepOr(def resource.Quantity) resource.Quantity {
	if r.Step != nil {
		return *r.Step
	}
	return def
}

// bounds returns the minimum and maximum in bytes or millicores.
func (r SizeRange) bounds(defStep resource.Quantity, milli bool) (lo, hi int64) {
	value := func(q resource.Quantity) int64 {
		if milli {
			return q.MilliValue()
		}
		return q.Value()
	}
	if r.Min != nil {
		lo = value(*r.Min)
	} else {
		lo = value(r.stepOr(defStep))
	}
	if r.Max != nil {
		hi = value(*r.Max)
	}
	return lo, hi
}

// Bounds reports the bounds of the profile's memory and CPU sizes for the
// views of the admin API and the docs: zero values where the dimension
// cannot be chosen.
func (sz *SizingConfig) Bounds() (memMin, memMax, cpuMin, cpuMax int64) {
	if sz == nil {
		return
	}
	if sz.Memory != nil {
		memMin, memMax = sz.Memory.bounds(DefaultMemoryStep, false)
	}
	if sz.CPU != nil {
		cpuMin, cpuMax = sz.CPU.bounds(DefaultCPUStep, true)
	}
	return
}

func upper(list []string) []string {
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = strings.ToUpper(s)
	}
	return out
}

// effectiveResources returns the resources the engine container gets: those
// of the podTemplate's engine container if it has any (they win over
// profile.resources, see internal/engine/kubernetes/render.go), else the
// profile's.
func effectiveResources(p *Profile) *corev1.ResourceRequirements {
	if t := p.PodTemplate; t != nil {
		for i := range t.Spec.Containers {
			c := &t.Spec.Containers[i]
			if c.Name == engineContainerName && (len(c.Resources.Requests) > 0 || len(c.Resources.Limits) > 0 ||
				len(c.Resources.Claims) > 0) {
				return &c.Resources
			}
		}
	}
	return &p.Resources
}

// primaryMemory is the memory a size replaces: the container's memory limit,
// else its request.
func primaryMemory(p Profile) (int64, bool) {
	rr := effectiveResources(&p)
	if q, ok := rr.Limits[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		return q.Value(), true
	}
	if q, ok := rr.Requests[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		return q.Value(), true
	}
	return 0, false
}

// primaryCPU is the CPU a size replaces, in millicores: the container's CPU
// request, else its limit.
func primaryCPU(p Profile) (int64, bool) {
	rr := effectiveResources(&p)
	if q, ok := rr.Requests[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		return q.MilliValue(), true
	}
	if q, ok := rr.Limits[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		return q.MilliValue(), true
	}
	return 0, false
}

// SizedProfile returns the profile name scaled to size: a copy of the
// profile (the configuration stays untouched) whose resources and DuckDB
// settings follow the requested memory and CPU in the profile's own
// proportions:
//
//   - memory: the memory limit (or, without one, the request) becomes the
//     requested value, the other one keeps its ratio to it; memory_limit,
//     max_temp_directory_size and, for spill on the node's disk, the
//     ephemeral-storage limit (spill plus the profile's headroom above it)
//     scale by the same factor;
//   - cpu: the CPU request (or, without one, the limit) becomes the
//     requested value, a CPU limit keeps its ratio to it, and threads scales
//     by the same factor (at least 1).
//
// Values the profile does not set stay unset. The zero size returns the
// profile as configured. The size must be one the profile allows
// (ResolveSize); otherwise SizedProfile fails, and an engine of that size
// counts as outdated.
func (c *Config) SizedProfile(name string, size Size) (Profile, error) {
	p, ok := c.Profiles[name]
	if !ok {
		return Profile{}, fmt.Errorf("unknown profile %q", name)
	}
	if size.IsZero() {
		return p, nil
	}
	if err := c.checkSize(name, p, size); err != nil {
		return Profile{}, err
	}
	return scaleProfile(p, size)
}

// checkSize checks a size against the profile's current bounds (the
// configuration may have changed since the engine started).
func (c *Config) checkSize(name string, p Profile, size Size) error {
	sz := p.Sizing
	if sz == nil {
		return fmt.Errorf("%w: profile %q does not allow choosing the engine size", ErrSizeDenied, name)
	}
	check := func(v int64, r *SizeRange, def resource.Quantity, milli bool, dim string) error {
		if v == 0 {
			return nil
		}
		if r == nil {
			return fmt.Errorf("%w: profile %q does not allow choosing the %s", ErrSizeDenied, name, dim)
		}
		lo, hi := r.bounds(def, milli)
		step := r.stepOr(def)
		s := step.Value()
		if milli {
			s = step.MilliValue()
		}
		if v < lo || v > hi || s <= 0 || v%s != 0 {
			return fmt.Errorf("%w: %s of size %q is outside the bounds of profile %q", ErrSizeDenied, dim, size, name)
		}
		return nil
	}
	if err := check(size.MemoryBytes, sz.Memory, DefaultMemoryStep, false, "memory"); err != nil {
		return err
	}
	return check(size.CPUMilli, sz.CPU, DefaultCPUStep, true, "cpu")
}

// scaleProfile applies a size to a copy of p (see SizedProfile).
func scaleProfile(p Profile, size Size) (Profile, error) {
	q := p
	q.Settings = maps.Clone(p.Settings)
	q.Resources = *p.Resources.DeepCopy()
	if p.PodTemplate != nil {
		q.PodTemplate = p.PodTemplate.DeepCopy()
	}
	// The scaled profile is a fixed size, not a template.
	q.Sizing = nil
	rr := effectiveResources(&q)
	if size.MemoryBytes != 0 {
		def, ok := primaryMemory(p)
		if !ok {
			return Profile{}, errors.New("the profile has no memory limit or request to scale")
		}
		scaleMemory(&q, rr, size.MemoryBytes, ratio{size.MemoryBytes, def})
	}
	if size.CPUMilli != 0 {
		def, ok := primaryCPU(p)
		if !ok {
			return Profile{}, errors.New("the profile has no CPU request or limit to scale")
		}
		scaleCPU(&q, rr, size.CPUMilli, ratio{size.CPUMilli, def})
	}
	return q, nil
}

// ratio is the factor by which a size scales the profile: the new value over
// the profile's own. Values scale in integers, so that a quantity keeps its
// exact share (floats would overshoot by one unit when rounded up).
type ratio struct{ num, den int64 }

// ceil returns v·num/den, rounded up.
func (r ratio) ceil(v int64) int64 {
	x := new(big.Int).Mul(big.NewInt(v), big.NewInt(r.num))
	d := big.NewInt(r.den)
	x.Add(x, d).Sub(x, big.NewInt(1))
	return x.Quo(x, d).Int64()
}

// round returns v·num/den, rounded half up.
func (r ratio) round(v int64) int64 {
	x := new(big.Int).Mul(big.NewInt(2*v), big.NewInt(r.num))
	d := big.NewInt(2 * r.den)
	x.Add(x, big.NewInt(r.den))
	return x.Quo(x, d).Int64()
}

// mib rounds bytes up to whole MiB.
func mib(b int64) int64 {
	return roundUp(b, 1<<20)
}

func scaleMemory(q *Profile, rr *corev1.ResourceRequirements, bytes int64, f ratio) {
	limit, hasLimit := rr.Limits[corev1.ResourceMemory]
	request, hasRequest := rr.Requests[corev1.ResourceMemory]
	switch {
	case hasLimit && limit.Sign() > 0:
		rr.Limits[corev1.ResourceMemory] = *resource.NewQuantity(bytes, resource.BinarySI)
		if hasRequest {
			r := bytes
			if request.Cmp(limit) != 0 {
				r = min(mib(f.ceil(request.Value())), bytes)
			}
			rr.Requests[corev1.ResourceMemory] = *resource.NewQuantity(r, resource.BinarySI)
		}
	default:
		rr.Requests[corev1.ResourceMemory] = *resource.NewQuantity(bytes, resource.BinarySI)
	}
	// DuckDB's memory_limit keeps its share of the container memory; written
	// in MiB, an explicit binary unit.
	if _, v, ok := duckdbSetting(*q, "memory_limit"); ok {
		if b, ok := DuckDBBytes(v); ok {
			setDuckDBSetting(q, "memory_limit", fmt.Sprintf("%dMiB", mib(f.ceil(b))>>20))
		}
	}
	// The spill space scales with the memory, and the disk limit keeps its
	// headroom above it.
	if _, v, ok := duckdbSetting(*q, "max_temp_directory_size"); ok {
		if b, ok := DuckDBBytes(v); ok {
			spill := mib(f.ceil(b))
			setDuckDBSetting(q, "max_temp_directory_size", fmt.Sprintf("%dMiB", spill>>20))
			if disk, ok := rr.Limits[corev1.ResourceEphemeralStorage]; ok && disk.Sign() > 0 && spillOnDisk(*q) {
				headroom := disk.Value() - b
				if headroom <= 0 {
					headroom = 2 << 30
				}
				rr.Limits[corev1.ResourceEphemeralStorage] = *resource.NewQuantity(spill+headroom, resource.BinarySI)
			}
		}
	}
}

func scaleCPU(q *Profile, rr *corev1.ResourceRequirements, milli int64, f ratio) {
	request, hasRequest := rr.Requests[corev1.ResourceCPU]
	limit, hasLimit := rr.Limits[corev1.ResourceCPU]
	switch {
	case hasRequest && request.Sign() > 0:
		rr.Requests[corev1.ResourceCPU] = *resource.NewMilliQuantity(milli, resource.DecimalSI)
		if hasLimit && limit.Sign() > 0 {
			l := max(f.ceil(limit.MilliValue()), milli)
			rr.Limits[corev1.ResourceCPU] = *resource.NewMilliQuantity(l, resource.DecimalSI)
		}
	default:
		rr.Limits[corev1.ResourceCPU] = *resource.NewMilliQuantity(milli, resource.DecimalSI)
	}
	if _, v, ok := duckdbSetting(*q, "threads"); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			setDuckDBSetting(q, "threads", strconv.Itoa(int(max(1, f.round(int64(n))))))
		}
	}
}

// setDuckDBSetting sets a DuckDB setting under every spelling the profile
// uses for it (duckdbSettingNames), so that no other spelling overrides it.
func setDuckDBSetting(p *Profile, setting, value string) {
	for k := range p.Settings {
		for _, n := range duckdbSettingNames[setting] {
			if strings.EqualFold(k, n) {
				p.Settings[k] = value
			}
		}
	}
}

// validateSizing checks profiles.<name>.sizing.
func validateSizing(name string, p Profile, providerType string) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	sz := p.Sizing
	if providerType == "static" {
		add("profiles.%s.sizing needs a provider that launches engines (kubernetes or process)", name)
	}
	if p.Persistence != nil {
		add("profiles.%s.sizing cannot be combined with persistence: every size would be an engine key with a "+
			"data volume of its own", name)
	}
	if sz.Memory == nil && sz.CPU == nil {
		add("profiles.%s.sizing needs memory or cpu", name)
	}
	for _, l := range sz.ShareLevels {
		if !validShareLevels[strings.ToUpper(l)] {
			add("profiles.%s.sizing.shareLevels: unknown share level %q", name, l)
		}
	}
	checkRange := func(r *SizeRange, defStep resource.Quantity, milli bool, dim string) {
		field := fmt.Sprintf("profiles.%s.sizing.%s", name, dim)
		if r.Max == nil || r.Max.Sign() <= 0 {
			add("%s.max is required and must be positive", field)
			return
		}
		for what, q := range map[string]*resource.Quantity{"min": r.Min, "step": r.Step} {
			if q != nil && q.Sign() <= 0 {
				add("%s.%s must be positive", field, what)
				return
			}
		}
		step := r.stepOr(defStep)
		if milli {
			if step.MilliValue() < 1 {
				add("%s.step must be at least 1m", field)
			}
		} else if step.Value() < 1<<20 || step.Value()%(1<<20) != 0 {
			add("%s.step must be a multiple of 1Mi", field)
		}
		if lo, hi := r.bounds(defStep, milli); lo > hi {
			add("%s.min must not be above max", field)
		} else {
			s := step.Value()
			if milli {
				s = step.MilliValue()
			}
			if s > 0 && roundUp(lo, s) > hi-hi%s {
				add("%s allows no size: no multiple of the step lies between min and max", field)
			}
		}
	}
	if sz.Memory != nil {
		checkRange(sz.Memory, DefaultMemoryStep, false, "memory")
		if _, ok := primaryMemory(p); !ok {
			add("profiles.%s.sizing.memory needs a memory limit or request in the profile's resources to scale", name)
		}
	}
	if sz.CPU != nil {
		checkRange(sz.CPU, DefaultCPUStep, true, "cpu")
		if _, ok := primaryCPU(p); !ok {
			add("profiles.%s.sizing.cpu needs a CPU request or limit in the profile's resources to scale", name)
		}
	}
	return errs
}

// SizeBounds returns the smallest and the largest size the profile allows
// (zero sizes if it allows none), for checks of the rendered pods.
func (p Profile) SizeBounds() (lo, hi Size) {
	sz := p.Sizing
	if sz == nil {
		return
	}
	if sz.Memory != nil {
		lo.MemoryBytes, hi.MemoryBytes = sz.Memory.bounds(DefaultMemoryStep, false)
		stepQ := sz.Memory.stepOr(DefaultMemoryStep)
		step := stepQ.Value()
		lo.MemoryBytes = roundUp(lo.MemoryBytes, step)
		hi.MemoryBytes -= hi.MemoryBytes % step
	}
	if sz.CPU != nil {
		lo.CPUMilli, hi.CPUMilli = sz.CPU.bounds(DefaultCPUStep, true)
		stepQ := sz.CPU.stepOr(DefaultCPUStep)
		step := stepQ.MilliValue()
		lo.CPUMilli = roundUp(lo.CPUMilli, step)
		hi.CPUMilli -= hi.CPUMilli % step
	}
	return
}

func roundUp(v, step int64) int64 {
	if step <= 0 {
		return v
	}
	if rem := v % step; rem != 0 {
		v += step - rem
	}
	return v
}

// sizingWarnings runs the size checks (sizeWarnings) on the smallest and the
// largest size a profile with sizing allows, and warns about values of the
// profile that a size cannot scale.
func sizingWarnings(name string, p Profile) []string {
	sz := p.Sizing
	if sz == nil {
		return nil
	}
	var out []string
	if sz.Memory != nil {
		if _, v, ok := duckdbSetting(p, "memory_limit"); ok {
			if _, ok := DuckDBBytes(v); !ok {
				out = append(out, fmt.Sprintf("profiles.%s.settings.memory_limit %q is not a size in bytes: a "+
					"requested memory does not scale it", name, v))
			}
		}
	}
	lo, hi := p.SizeBounds()
	seen := map[string]bool{}
	for _, s := range []Size{lo, hi} {
		if s.IsZero() {
			continue
		}
		q, err := scaleProfile(p, s)
		if err != nil {
			continue // validateSizing reports it
		}
		label := fmt.Sprintf("%s (size %s)", name, s)
		for _, w := range sizeWarnings(label, q) {
			if !seen[w] {
				seen[w] = true
				out = append(out, w)
			}
		}
	}
	return out
}

// sizeDefaultWarnings warns about default sizes (defaults and
// overrides[].defaults) that no profile accepts: they never apply, and
// sessions keep the size of their profile.
func (c *Config) sizeDefaultWarnings() []string {
	fits := func(memory, cpu string) bool {
		for name, p := range c.Profiles {
			if p.Sizing == nil {
				continue
			}
			levels := p.Sizing.ShareLevels
			if len(levels) == 0 {
				levels = DefaultSizingShareLevels
			}
			for _, l := range levels {
				if _, err := c.ResolveSize(name, l, memory, cpu); err == nil {
					return true
				}
			}
		}
		return false
	}
	var out []string
	check := func(field string, d SessionOptions) {
		if d.Memory != "" && !fits(d.Memory, "") {
			out = append(out, fmt.Sprintf("%s.memory %q fits no profile's sizing: it never applies, and sessions "+
				"keep the memory of their profile", field, d.Memory))
		}
		if d.CPU != "" && !fits("", d.CPU) {
			out = append(out, fmt.Sprintf("%s.cpu %q fits no profile's sizing: it never applies, and sessions "+
				"keep the CPU of their profile", field, d.CPU))
		}
	}
	check("defaults", c.Defaults)
	for i, o := range c.Overrides {
		check(fmt.Sprintf("overrides[%d].defaults", i), o.Defaults)
	}
	return out
}
