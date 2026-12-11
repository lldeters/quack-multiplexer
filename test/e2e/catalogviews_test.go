package e2e

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"quackmux/internal/engine"
)

// update makes TestCatalogViewsFixtures write the rendered init SQL of
// scenario n instead of failing.
var update = flag.Bool("update", false, "write the init SQL of the catalogViews engines of scenario n (compose/config/catalogviews-*.sql)")

// Scenario n of run.sh: engines with catalogViews, started by docker compose
// with the init SQL that the gateway renders for the profiles of
// catalogViewsConfig.
var catalogViewsConfig = filepath.Join(composeDir, "config", "catalogviews.yaml")

// Variables of the engine image (images/engine/entrypoint.sh) that the
// catalogViews engines use besides the engine container contract.
const (
	envInitSQLFile = "QUACKMUX_INIT_SQL_FILE"
	// mountCatalogViewsSQL is where the engines find their init SQL.
	mountCatalogViewsSQL = "/etc/quackmux/init.sql"
)

// catalogViewsEngines are the compose services of scenario n, the profile of
// catalogViewsConfig whose init SQL each runs, the authorization function
// that catalog views must select on it, and the compose profile that keeps
// an engine that must not start out of "docker compose up".
var catalogViewsEngines = []struct {
	service, profile, function, composeProfile string
}{
	{"engine-views", "views", "quackmux_authorize_views", ""},
	{"engine-views-hardened", "hardened", "quackmux_authorize_views_hardened", ""},
	{"engine-views-listing", "listing", "quackmux_authorize_listing_views", ""},
	{"engine-views-custom", "custom", "", "views-custom"},
}

// catalogViewsSQLFile is the init SQL of a profile of catalogViewsConfig,
// relative to this package.
func catalogViewsSQLFile(profile string) string {
	return filepath.Join(composeDir, "config", "catalogviews-"+profile+".sql")
}

// TestCatalogViewsFixtures keeps scenario n in step with the gateway: each
// engine runs exactly the init SQL that engine.RenderInitSQL makes of its
// profile (macros of catalogviews.sql, the profile's own SQL, the selection
// of the authorization function), and validate warns about the profile whose
// engine must not start, and about no other.
func TestCatalogViewsFixtures(t *testing.T) {
	cfg := loadConfig(t, catalogViewsConfig)
	if n, want := len(cfg.Profiles), len(catalogViewsEngines); n != want {
		t.Errorf("%s: %d profiles, want %d, one for each engine of scenario n", catalogViewsConfig, n, want)
	}
	warnings := cfg.Warnings()
	if len(warnings) != 1 || !strings.HasPrefix(warnings[0], "profiles.custom.settings sets quack_authorization_function = 'e2e_authorize'") {
		t.Errorf("%s: want exactly the warning about profiles.custom.settings, got:\n%s",
			catalogViewsConfig, strings.Join(warnings, "\n"))
	}

	var cf composeProject
	if err := yaml.Unmarshal(readFile(t, composeFile), &cf); err != nil {
		t.Fatalf("%s: %v", composeFile, err)
	}
	env := readEnv(t)
	script := readFile(t, runScript)
	for _, e := range catalogViewsEngines {
		p, ok := cfg.Profiles[e.profile]
		if !ok || !p.CatalogViews {
			t.Errorf("%s: profile %s is missing or has no catalogViews", catalogViewsConfig, e.profile)
			continue
		}
		path := catalogViewsSQLFile(e.profile)
		want := engine.RenderInitSQL(p)
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			if *update {
				if err := os.WriteFile(path, []byte(want), 0o644); err != nil {
					t.Fatal(err)
				}
				t.Logf("updated %s", filepath.ToSlash(path))
			} else {
				t.Errorf("%s is not the init SQL the gateway renders for profile %s of %s; update it with\n"+
					"  go test ./test/e2e/ -run TestCatalogViewsFixtures -update",
					filepath.ToSlash(path), e.profile, catalogViewsConfig)
			}
		}

		svc, ok := cf.Services[e.service]
		if !ok {
			t.Errorf("%s: service %s is missing", composeFile, e.service)
			continue
		}
		vars := svc.Environment
		for k := range vars {
			if !slices.Contains(contractEnv, k) && k != envInitSQLFile {
				t.Errorf("%s: %s sets %s, which neither the engine container contract nor %s is", composeFile, e.service, k, envInitSQLFile)
			}
		}
		// The rendered SQL is the whole init SQL: an init SQL from the
		// environment would run before it.
		if _, set := vars[engine.EnvInitSQL]; set || vars[envInitSQLFile] != mountCatalogViewsSQL {
			t.Errorf("%s: %s must run its init SQL from %s=%s only", composeFile, e.service, envInitSQLFile, mountCatalogViewsSQL)
		}
		if mount := "./config/" + filepath.Base(path) + ":" + mountCatalogViewsSQL + ":ro"; !slices.Equal(svc.Volumes, []string{mount}) {
			t.Errorf("%s: %s mounts %q, want %q", composeFile, e.service, svc.Volumes, mount)
		}
		if got, want := vars[engine.EnvPostStartSQL], strings.TrimSpace(engine.RenderPostStartSQL(p)); strings.TrimSpace(got) != want {
			t.Errorf("%s: %s gets %s=%q, want the post-start SQL of profile %s, %q", composeFile, e.service, engine.EnvPostStartSQL, got, e.profile, want)
		}
		if got, ref := vars[engine.EnvToken], "${E2E_ENGINE_VIEWS_TOKEN:?"; !strings.HasPrefix(got, ref) {
			t.Errorf("%s: %s gets %s=%q, want a reference to E2E_ENGINE_VIEWS_TOKEN", composeFile, e.service, engine.EnvToken, got)
		}
		if !svc.ReadOnly || svc.PullPolicy != "never" {
			t.Errorf("%s: %s must use the local image (pull_policy: never) with a read-only root file system", composeFile, e.service)
		}
		if e.composeProfile == "" && len(svc.Profiles) > 0 || e.composeProfile != "" && !slices.Equal(svc.Profiles, []string{e.composeProfile}) {
			t.Errorf("%s: %s has the compose profiles %q, want %q", composeFile, e.service, svc.Profiles, e.composeProfile)
		}
		// run.sh attaches each engine that starts and expects its function.
		if !bytes.Contains(script, []byte(e.service)) {
			t.Errorf("%s does not use %s", runScript, e.service)
		}
		if e.function != "" && !bytes.Contains(script, []byte(e.function)) {
			t.Errorf("%s does not expect %s on %s", runScript, e.function, e.service)
		}
	}
	if !bytes.Contains(script, []byte("run_scenario n ")) {
		t.Errorf("%s does not run scenario n", runScript)
	}
	if n := len(env["E2E_ENGINE_VIEWS_TOKEN"]); n < 16 {
		t.Errorf("%s: E2E_ENGINE_VIEWS_TOKEN has %d characters, the engine image needs at least 16", envFile, n)
	}
}
