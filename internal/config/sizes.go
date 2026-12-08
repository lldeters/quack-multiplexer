package config

import (
	"fmt"
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// duckdbSizeRE matches the memory sizes DuckDB accepts for memory_limit and
// max_temp_directory_size: a number (decimals and an exponent allowed) and
// a unit, such as 3GB, 1.5 GB, 8GiB, 4G or 2 gigabytes.
var duckdbSizeRE = regexp.MustCompile(`(?i)^\s*((?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:e[+-]?[0-9]+)?)\s*([a-z]+)\s*$`)

// duckdbUnits are the units of DuckDB's memory sizes (case-insensitive):
// the decimal ones with their one-letter and long forms, and the binary
// ones.
var duckdbUnits = map[string]float64{
	"b": 1, "byte": 1, "bytes": 1,
	"k": 1e3, "kb": 1e3, "kilobyte": 1e3, "kilobytes": 1e3,
	"m": 1e6, "mb": 1e6, "megabyte": 1e6, "megabytes": 1e6,
	"g": 1e9, "gb": 1e9, "gigabyte": 1e9, "gigabytes": 1e9,
	"t": 1e12, "tb": 1e12, "terabyte": 1e12, "terabytes": 1e12,
	"kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
}

// DuckDBBytes parses a DuckDB memory size: K, M, G and T (KB, MB, GB, TB,
// kilobytes, ...) are powers of 1000, KiB, MiB, GiB and TiB powers of 1024.
// ok is false for anything else (a percentage, an empty string, a size
// without a unit).
func DuckDBBytes(s string) (n int64, ok bool) {
	m := duckdbSizeRE.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	unit, known := duckdbUnits[strings.ToLower(m[2])]
	if !known {
		return 0, false
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, false
	}
	b := v * unit
	if math.IsInf(b, 0) || math.IsNaN(b) || b > math.MaxInt64 {
		return 0, false
	}
	return int64(b), true
}

// duckdbSettingNames are the names DuckDB accepts for the settings the
// size checks read.
var duckdbSettingNames = map[string][]string{
	"memory_limit":            {"memory_limit", "max_memory"},
	"threads":                 {"threads", "worker_threads"},
	"max_temp_directory_size": {"max_temp_directory_size"},
	"temp_directory":          {"temp_directory"},
}

// duckdbSetting returns the value of a DuckDB setting of the profile,
// whatever the case of its name and under each of its names. The gateway
// applies the settings sorted by name, so of several spellings the last one
// in that order wins.
func duckdbSetting(p Profile, setting string) (name, value string, ok bool) {
	keys := make([]string, 0, len(p.Settings))
	for k := range p.Settings {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		for _, n := range duckdbSettingNames[setting] {
			if strings.EqualFold(k, n) {
				name, value, ok = k, p.Settings[k], true
			}
		}
	}
	return name, value, ok
}

// spillOnDisk reports whether DuckDB's temp directory of a profile is on an
// emptyDir on the node's disk, which counts towards limits.ephemeral-storage:
// the /tmp the gateway mounts (DuckDB's default with ":memory:", and with a
// database file there), or an emptyDir of the podTemplate. A data volume
// (persistence, a volume of the podTemplate) is not.
func spillOnDisk(p Profile) bool {
	_, dir, ok := duckdbSetting(p, "temp_directory")
	switch {
	case ok && dir != "":
	case p.Database == "" || p.Database == ":memory:":
		dir = ".tmp" // in the working directory, /tmp
	default:
		dir = p.Database + ".tmp"
	}
	if !path.IsAbs(dir) {
		dir = path.Join(engineWorkDir, dir)
	}
	dir = path.Clean(dir)
	under := func(mount string) bool {
		mount = path.Clean(mount)
		return dir == mount || strings.HasPrefix(dir, strings.TrimSuffix(mount, "/")+"/")
	}
	// The mount that holds dir: the longest one above it.
	best, onDisk := "", false
	consider := func(mount string, disk bool) {
		if under(mount) && len(path.Clean(mount)) > len(best) {
			best, onDisk = path.Clean(mount), disk
		}
	}
	consider(engineWorkDir, true) // the gateway's emptyDir, unless the template mounts /tmp
	if ps := p.Persistence; ps != nil {
		consider(ps.MountPath, false)
	}
	if t := p.PodTemplate; t != nil {
		for _, c := range t.Spec.Containers {
			if c.Name != engineContainerName {
				continue
			}
			for _, vm := range c.VolumeMounts {
				consider(vm.MountPath, emptyDirOnDisk(t.Spec.Volumes, vm.Name))
			}
		}
	}
	return onDisk
}

const (
	// engineWorkDir is the working directory of the engine container and the
	// emptyDir the gateway mounts at /tmp (images/engine,
	// internal/engine/kubernetes).
	engineWorkDir = "/tmp"
	// engineContainerName is the name of the engine container in a
	// podTemplate.
	engineContainerName = "engine"
)

// emptyDirOnDisk reports whether the volume called name is an emptyDir on
// the node's disk (not in memory).
func emptyDirOnDisk(volumes []corev1.Volume, name string) bool {
	for _, v := range volumes {
		if v.Name == name {
			return v.EmptyDir != nil && v.EmptyDir.Medium != corev1.StorageMediumMemory
		}
	}
	return false
}

// sizeWarnings checks the DuckDB settings of a profile against the
// resources of its container, by the rules of the shipped engine sizes
// (deploy/kubernetes/README.md, "Engine-Größen"):
//
//   - memory_limit stays below about 90% of limits.memory: DuckDB allocates
//     outside its buffer manager too, and a container at its limit is
//     OOM-killed instead of spilling;
//   - max_temp_directory_size stays below limits.ephemeral-storage when the
//     spill goes to an emptyDir on the node's disk (spillOnDisk): beyond it
//     the kubelet evicts the engine instead of DuckDB failing the query;
//   - threads does not exceed limits.cpu: more threads than the container
//     may use are throttled.
func sizeWarnings(name string, p Profile) []string {
	var out []string
	limits := p.Resources.Limits
	if key, s, ok := duckdbSetting(p, "memory_limit"); ok {
		mem, hasMem := limits[corev1.ResourceMemory]
		if b, ok := DuckDBBytes(s); ok && hasMem && mem.Value() > 0 && float64(b) > 0.9*float64(mem.Value()) {
			out = append(out, fmt.Sprintf("profiles.%s.settings.%s %s is %.0f%% of limits.memory %s: "+
				"DuckDB also allocates outside its buffer manager, so the engine can be OOM-killed before it "+
				"spills; keep it at about 75%%", name, key, s, 100*float64(b)/float64(mem.Value()), mem.String()))
		}
	}
	if key, s, ok := duckdbSetting(p, "max_temp_directory_size"); ok && spillOnDisk(p) {
		disk, hasDisk := limits[corev1.ResourceEphemeralStorage]
		if b, ok := DuckDBBytes(s); ok && hasDisk && disk.Value() > 0 && b >= disk.Value() {
			out = append(out, fmt.Sprintf("profiles.%s.settings.%s %s is not below "+
				"limits.ephemeral-storage %s: the kubelet evicts the engine before DuckDB stops spilling; set "+
				"the limit about 2Gi above it", name, key, s, disk.String()))
		}
	}
	if key, s, ok := duckdbSetting(p, "threads"); ok {
		cpu, hasCPU := limits[corev1.ResourceCPU]
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && hasCPU && cpu.MilliValue() > 0 &&
			int64(n)*1000 > cpu.MilliValue() {
			out = append(out, fmt.Sprintf("profiles.%s.settings.%s %d exceeds limits.cpu %s: the threads are "+
				"throttled; lower threads or remove the CPU limit", name, key, n, cpu.String()))
		}
	}
	return out
}
