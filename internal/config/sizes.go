package config

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// duckdbSizeRE matches the memory sizes DuckDB accepts for memory_limit and
// max_temp_directory_size, such as 3GB, 1.5 GB or 8GiB.
var duckdbSizeRE = regexp.MustCompile(`(?i)^\s*([0-9]+(?:\.[0-9]+)?)\s*(b|bytes?|kb|mb|gb|tb|kib|mib|gib|tib)\s*$`)

var duckdbUnits = map[string]float64{
	"b": 1, "byte": 1, "bytes": 1,
	"kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12,
	"kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
}

// DuckDBBytes parses a DuckDB memory size: KB, MB, GB and TB are powers of
// 1000, KiB, MiB, GiB and TiB powers of 1024. ok is false for anything else
// (a percentage, an empty string).
func DuckDBBytes(s string) (n int64, ok bool) {
	m := duckdbSizeRE.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, false
	}
	b := v * duckdbUnits[strings.ToLower(m[2])]
	if b > math.MaxInt64 {
		return 0, false
	}
	return int64(b), true
}

// sizeWarnings checks the DuckDB settings of a profile against the
// resources of its container, by the rules of the shipped engine sizes
// (deploy/kubernetes/README.md, "Engine-Größen"):
//
//   - memory_limit stays below about 90% of limits.memory: DuckDB allocates
//     outside its buffer manager too, and a container at its limit is
//     OOM-killed instead of spilling;
//   - max_temp_directory_size stays below limits.ephemeral-storage when the
//     spill goes to the container's disk: beyond it the kubelet evicts the
//     engine instead of DuckDB failing the query;
//   - threads does not exceed limits.cpu: more threads than the container
//     may use are throttled.
func sizeWarnings(name string, p Profile) []string {
	var out []string
	limits := p.Resources.Limits
	if s, ok := p.Settings["memory_limit"]; ok {
		mem, hasMem := limits[corev1.ResourceMemory]
		if b, ok := DuckDBBytes(s); ok && hasMem && mem.Value() > 0 && float64(b) > 0.9*float64(mem.Value()) {
			out = append(out, fmt.Sprintf("profiles.%s.settings.memory_limit %s is %.0f%% of limits.memory %s: "+
				"DuckDB also allocates outside its buffer manager, so the engine can be OOM-killed before it "+
				"spills; keep it at about 75%%", name, s, 100*float64(b)/float64(mem.Value()), mem.String()))
		}
	}
	if s, ok := p.Settings["max_temp_directory_size"]; ok && p.Persistence == nil {
		disk, hasDisk := limits[corev1.ResourceEphemeralStorage]
		if b, ok := DuckDBBytes(s); ok && hasDisk && disk.Value() > 0 && b >= disk.Value() {
			out = append(out, fmt.Sprintf("profiles.%s.settings.max_temp_directory_size %s is not below "+
				"limits.ephemeral-storage %s: the kubelet evicts the engine before DuckDB stops spilling; set "+
				"the limit about 2Gi above it", name, s, disk.String()))
		}
	}
	if s, ok := p.Settings["threads"]; ok {
		cpu, hasCPU := limits[corev1.ResourceCPU]
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && hasCPU && cpu.MilliValue() > 0 &&
			int64(n)*1000 > cpu.MilliValue() {
			out = append(out, fmt.Sprintf("profiles.%s.settings.threads %d exceeds limits.cpu %s: the threads are "+
				"throttled; lower threads or remove the CPU limit", name, n, cpu.String()))
		}
	}
	return out
}
