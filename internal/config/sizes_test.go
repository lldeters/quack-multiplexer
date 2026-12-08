package config

import (
	"strings"
	"testing"
)

func TestDuckDBBytes(t *testing.T) {
	for s, want := range map[string]int64{
		"3GB": 3e9, "1.5GB": 1.5e9, "8GiB": 8 << 30, "700MB": 700e6, "64 GiB": 64 << 30, "2gib": 2 << 30,
		"512KiB": 512 << 10, "100 bytes": 100, "1TB": 1e12,
	} {
		if got, ok := DuckDBBytes(s); !ok || got != want {
			t.Errorf("DuckDBBytes(%q) = %d, %v; want %d", s, got, ok, want)
		}
	}
	for _, s := range []string{"", "80%", "3G", "GB", "-1GB", "1e3GB"} {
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
