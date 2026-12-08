package config

import (
	"strings"
	"testing"
)

func TestDuckDBBytes(t *testing.T) {
	for s, want := range map[string]int64{
		"3GB": 3e9, "1.5GB": 1.5e9, "8GiB": 8 << 30, "700MB": 700e6, "64 GiB": 64 << 30, "2gib": 2 << 30,
		"512KiB": 512 << 10, "100 bytes": 100, "1TB": 1e12,
		// DuckDB's one-letter and long units, and exponents.
		"3G": 3e9, "3g": 3e9, "4 gigabytes": 4e9, "1 gigabyte": 1e9, "500m": 500e6, "2 kilobytes": 2e3,
		"1t": 1e12, "1e9b": 1e9, "1.5e3MB": 1.5e9, ".5GB": 5e8, "1E3 MB": 1e9,
	} {
		if got, ok := DuckDBBytes(s); !ok || got != want {
			t.Errorf("DuckDBBytes(%q) = %d, %v; want %d", s, got, ok, want)
		}
	}
	for _, s := range []string{"", "80%", "GB", "-1GB", "3", "3 GX", "1e999GB"} {
		if got, ok := DuckDBBytes(s); ok {
			t.Errorf("DuckDBBytes(%q) = %d, want no size", s, got)
		}
	}
}

func TestSizeWarnings(t *testing.T) {
	const cfg = `
auth: {mode: none}
profiles:
  default:
    settings: {memory_limit: 3GB, threads: "2", max_temp_directory_size: 8GiB}
    resources:
      limits: {memory: 4Gi, ephemeral-storage: 10Gi}
  tight:
    settings: {memory_limit: 4GB, threads: "4", max_temp_directory_size: 8GiB}
    resources:
      limits: {cpu: "2", memory: 4Gi, ephemeral-storage: 8Gi}
  persistent:
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence: {size: 1Gi}
    settings: {max_temp_directory_size: 8GiB, temp_directory: /data/spill}
    resources:
      limits: {ephemeral-storage: 4Gi}
  pools:
    warmPool: {size: 2}
    pool: {size: 3}
    maxEngines: 2
    maxEnginesPerUser: 2
`
	c, err := Parse([]byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.tight.settings.memory_limit 4GB is 93% of limits.memory 4Gi",
		"profiles.tight.settings.max_temp_directory_size 8GiB is not below limits.ephemeral-storage 8Gi",
		"profiles.tight.settings.threads 4 exceeds limits.cpu 2",
		"profiles.pools.warmPool.size (2) is not below maxEngines (2)",
		"profiles.pools.pool.size (3) is above maxEnginesPerUser (2)",
	} {
		if !strings.Contains(w, want) {
			t.Errorf("no warning %q in:\n%s", want, w)
		}
	}
	for _, quiet := range []string{"profiles.default.", "profiles.persistent.settings"} {
		if strings.Contains(w, quiet) {
			t.Errorf("unexpected warning for %s in:\n%s", quiet, w)
		}
	}

	// The engines of the static provider are not shaped by the profile.
	static, err := Parse([]byte(`
auth: {mode: none}
provider: {type: static, static: {engines: [{name: e, url: 'http://e:9494', token: t, shareLevel: SERVER}]}}
profiles:
  default:
    settings: {memory_limit: 4GB}
    resources:
      limits: {memory: 4Gi}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range static.Warnings() {
		if strings.Contains(msg, "limits.memory") {
			t.Errorf("size warning with provider static: %s", msg)
		}
	}
}

func TestProfileLimitsMustNotBeNegative(t *testing.T) {
	_, err := Parse([]byte("auth: {mode: none}\nprofiles:\n  default: {maxEngines: -1}\n"))
	if err == nil || !strings.Contains(err.Error(), "profiles.default.maxEngines and maxEnginesPerUser must not be negative") {
		t.Fatalf("got %v", err)
	}
}

// The checks read DuckDB's settings under each of their names and in any
// case, as DuckDB does.
func TestSizeWarningsReadSettingAliases(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
profiles:
  default:
    settings: {MEMORY_LIMIT: 4G, worker_threads: "4", Max_Temp_Directory_Size: 8GiB}
    resources:
      limits: {cpu: "2", memory: 4Gi, ephemeral-storage: 8Gi}
  aliased:
    settings: {max_memory: 4 gigabytes}
    resources:
      limits: {memory: 4Gi}
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.default.settings.MEMORY_LIMIT 4G is 93% of limits.memory 4Gi",
		"profiles.default.settings.worker_threads 4 exceeds limits.cpu 2",
		"profiles.default.settings.Max_Temp_Directory_Size 8GiB is not below limits.ephemeral-storage 8Gi",
		"profiles.aliased.settings.max_memory 4 gigabytes is 93% of limits.memory 4Gi",
	} {
		if !strings.Contains(w, want) {
			t.Errorf("no warning %q in:\n%s", want, w)
		}
	}
}

// The spill check follows DuckDB's temp directory: it applies where the
// spill lands on an emptyDir on the node's disk (/tmp, an emptyDir of the
// podTemplate), also with persistence, and not on a data volume.
func TestSpillWarningFollowsTheTempDirectory(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
defaults: {profile: memory}
profiles:
  memory:
    settings: {max_temp_directory_size: 8GiB}
    resources: {limits: {ephemeral-storage: 4Gi}}
  persistent-tmp:
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence: {size: 1Gi}
    settings: {max_temp_directory_size: 8GiB, temp_directory: /tmp/duckdb-spill}
    resources: {limits: {ephemeral-storage: 4Gi}}
  persistent-volume:
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence: {size: 1Gi}
    settings: {max_temp_directory_size: 8GiB}
    resources: {limits: {ephemeral-storage: 4Gi}}
  persistent-memory:
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence: {size: 1Gi}
    database: ":memory:"
    initSQL: "ATTACH '/data/x.duckdb' AS x"
    settings: {max_temp_directory_size: 8GiB}
    resources: {limits: {ephemeral-storage: 4Gi}}
  template-volume:
    settings: {max_temp_directory_size: 8GiB, temp_directory: /spill/duckdb}
    resources: {limits: {ephemeral-storage: 4Gi}}
    podTemplate:
      spec:
        containers:
          - name: engine
            volumeMounts: [{name: spill, mountPath: /spill}]
        volumes:
          - name: spill
            persistentVolumeClaim: {claimName: spill}
  template-emptydir:
    settings: {max_temp_directory_size: 8GiB, temp_directory: /scratch}
    resources: {limits: {ephemeral-storage: 4Gi}}
    podTemplate:
      spec:
        containers:
          - name: engine
            volumeMounts: [{name: scratch, mountPath: /scratch}]
        volumes:
          - name: scratch
            emptyDir: {}
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	for name, warn := range map[string]bool{
		"memory": true, "persistent-tmp": true, "persistent-memory": true, "template-emptydir": true,
		"persistent-volume": false, "template-volume": false,
	} {
		got := strings.Contains(w, "profiles."+name+".settings.max_temp_directory_size")
		if got != warn {
			t.Errorf("%s: spill warning %v, want %v, in:\n%s", name, got, warn, w)
		}
	}
}
