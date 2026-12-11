package helm

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"quackmux/internal/config"
)

// budgetSeconds is the shutdown budget of a configuration (handover, label
// removal, deregistration delay and drain, config.ShutdownBudget) in whole
// seconds, rounded down.
func budgetSeconds(cfg *config.Config) int64 {
	return int64(math.Floor(cfg.ShutdownBudget().Seconds()))
}

// gracePeriod returns terminationGracePeriodSeconds of the gateway pod.
func gracePeriod(t *testing.T, objs []object) int64 {
	t.Helper()
	v, ok := get(mustFind(t, objs, "Deployment", "quackmux"), "spec", "template", "spec", "terminationGracePeriodSeconds").(float64)
	if !ok {
		t.Fatal("the gateway pod has no terminationGracePeriodSeconds")
	}
	return int64(v)
}

// checkGracePeriods checks difference 5 (manifest_test.go) and removes it
// from both renderings: the chart computes terminationGracePeriodSeconds
// (the shutdown budget plus 15s), Kustomize sets one that is greater than
// the budget and at most the 600s of the cluster autoscaler.
func checkGracePeriods(t *testing.T, chart, kustomized []object) {
	t.Helper()
	budget := budgetSeconds(validateConfig(t, configText(t, chart)))
	if got := gracePeriod(t, chart); got != budget+15 {
		t.Errorf("the chart's terminationGracePeriodSeconds is %d, want the shutdown budget %ds plus 15", got, budget)
	}
	if got := gracePeriod(t, kustomized); got <= budget || got > 600 {
		t.Errorf("Kustomize's terminationGracePeriodSeconds is %d, want more than the shutdown budget %ds and at most 600", got, budget)
	}
	for _, objs := range [][]object{chart, kustomized} {
		delete(mapAt(mustFind(t, objs, "Deployment", "quackmux"), "spec", "template", "spec"), "terminationGracePeriodSeconds")
	}
}

// shutdownCases are configurations with different shutdown budgets, as
// arguments of helm template. The shipped configurations set
// server.drainTimeout; null removes it (and the other settings) so that the
// gateway's defaults apply. The deprecated server.shutdownTimeout applies
// without that: the chart drops the shipped drainTimeout when the values set
// server.shutdownTimeout but not server.drainTimeout.
type shutdownCase struct {
	name string
	args []string
}

var shutdownCases = []shutdownCase{
	{"base", nil},
	{"base, drainTimeout 1m30s", []string{"--set-json", `config.server.drainTimeout="1m30s"`}},
	{"base, drainTimeout 500ms", []string{"--set-json", `config.server.drainTimeout="500ms"`}},
	{"base, drainTimeout 0s", []string{"--set-json", `config.server.drainTimeout="0s"`}},
	{"base, drainTimeout \"0\"", []string{"--set-json", `config.server.drainTimeout="0"`}},
	{"base, drainTimeout 0", []string{"--set-json", `config.server.drainTimeout=0`}},
	{"base, drainTimeout 2h", []string{"--set-json", `config.server.drainTimeout="2h"`}},
	{"base, drainTimeout 44.5", []string{"--set-json", `config.server.drainTimeout=44.5`}},
	{"base, drainTimeout \"120\"", []string{"--set-json", `config.server.drainTimeout="120"`}},
	{"base, default drainTimeout", []string{"--set-json", `config.server.drainTimeout=null`}},
	{"base, shutdownTimeout alias", []string{"--set-json", `config.server.drainTimeout=null`, "--set-json", `config.server.shutdownTimeout="45s"`}},
	{"base, both", []string{"--set-json", `config.server.drainTimeout="1m"`, "--set-json", `config.server.shutdownTimeout="45s"`}},
	// Values of charts up to 0.2.x, which knew only server.shutdownTimeout.
	{"base, shutdownTimeout only", []string{"--set-json", `config.server.shutdownTimeout="120s"`}},
	{"base, shutdownTimeout null", []string{"--set-json", `config.server.shutdownTimeout=null`}},
	{"ha", []string{"--set", "ha.enabled=true"}},
	{"ha, drainTimeout 1m", []string{"--set", "ha.enabled=true", "--set-json", `config.server.drainTimeout="1m"`}},
	// The sum is exact: 10.5 + 2 + 0.7 + 30.9 = 44.1s, not 10 + 2 + 0 + 30.
	{"ha, fractions", []string{"--set", "ha.enabled=true", "--set-json", `config.ha.handoverTimeout="10.5s"`,
		"--set-json", `config.ha.deregistrationDelay=0.7`, "--set-json", `config.server.drainTimeout="30.9s"`}},
	{"ha, gateway defaults", []string{"--set", "ha.enabled=true", "--set-json", `config.server.drainTimeout=null`,
		"--set-json", `config.ha.handoverTimeout=null`, "--set-json", `config.ha.deregistrationDelay=null`}},
	{"ha, shutdownTimeout alias", []string{"--set", "ha.enabled=true", "--set-json", `config.server.drainTimeout=null`,
		"--set-json", `config.server.shutdownTimeout="2m"`}},
	{"ha, shutdownTimeout only", []string{"--set", "ha.enabled=true", "--set-json", `config.server.shutdownTimeout="1m"`}},
	{"ha, no delay", []string{"--set", "ha.enabled=true", "--set-json", `config.ha.deregistrationDelay="0s"`}},
}

// TestChartGracePeriod checks terminationGracePeriodSeconds: by default the
// chart computes it from the configuration, the shutdown budget
// (ha.handoverTimeout + 2s for the label removal + ha.deregistrationDelay +
// server.drainTimeout with ha.enabled, server.drainTimeout without) plus 15s,
// and it refuses an
// explicit value that is not greater than the budget: the kubelet would kill
// the gateway before it answers the requests it has read (shortly before
// the end of the drain), and a client may send a query again. The chart
// reads the durations like the gateway: every case is checked against
// config.Parse.
func TestChartGracePeriod(t *testing.T) {
	want := map[string]int64{"base": 45, "ha": 580, "ha, fractions": 59, "ha, gateway defaults": 580, "base, drainTimeout 44.5": 59,
		"base, shutdownTimeout only": 135, "base, shutdownTimeout null": 45, "ha, shutdownTimeout only": 100}
	for _, tc := range shutdownCases {
		t.Run(tc.name, func(t *testing.T) {
			objs := render(t, "quackmux", tc.args...)
			cfg := validateConfig(t, configText(t, objs))
			budget := budgetSeconds(cfg)
			got := gracePeriod(t, objs)
			if got != budget+15 {
				t.Errorf("computed terminationGracePeriodSeconds %d, want the shutdown budget %ds plus 15", got, budget)
			}
			if w, ok := want[tc.name]; ok && got != w {
				t.Errorf("computed terminationGracePeriodSeconds %d, want %d", got, w)
			}

			if _, err := helmTemplate(t, "quackmux", append(tc.args, "--set", fmt.Sprintf("terminationGracePeriodSeconds=%d", budget+1))...); err != nil {
				t.Errorf("budget %ds: the chart refuses terminationGracePeriodSeconds %d: %v", budget, budget+1, err)
			}
			_, err := helmTemplate(t, "quackmux", append(tc.args, "--set", fmt.Sprintf("terminationGracePeriodSeconds=%d", budget))...)
			sum := "server.drainTimeout of the configuration"
			if strings.HasPrefix(tc.name, "ha") {
				sum = "ha.handoverTimeout + 2s + ha.deregistrationDelay + server.drainTimeout of the configuration"
			}
			if want := cfg.ShutdownBudgetSum() + " of the configuration"; sum != want {
				t.Errorf("the test expects %q, the gateway names the sum %q", sum, want)
			}
			if err == nil || !strings.Contains(err.Error(), "must be greater than "+sum) {
				t.Errorf("budget %ds: want a refusal of terminationGracePeriodSeconds %d naming %q, got %v", budget, budget, sum, err)
			}
		})
	}
}

// renderNotes renders the chart's NOTES.txt, which helm template leaves
// out: a copy of the chart defines it as a template and puts it into a
// ConfigMap.
func renderNotes(t *testing.T, args ...string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "quackmux")
	if err := os.CopyFS(dir, os.DirFS(chartDir)); err != nil {
		t.Fatal(err)
	}
	notesFile := filepath.Join(dir, "templates", "NOTES.txt")
	notes, err := os.ReadFile(notesFile)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"_notes.tpl": "{{- define \"quackmux.notesProbe\" -}}\n" + string(notes) + "{{- end -}}\n",
		"notes-probe.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-probe\n" +
			"data:\n  notes: {{ include \"quackmux.notesProbe\" . | toJson }}\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, "templates", name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(notesFile); err != nil {
		t.Fatal(err)
	}
	out, err := helmTemplateChart(t, dir, "quackmux", args...)
	if err != nil {
		t.Fatal(err)
	}
	text, _ := get(mustFind(t, parseObjects(t, out), "ConfigMap", "notes-probe"), "data", "notes").(string)
	if !strings.Contains(text, "rollout status") {
		t.Fatalf("no notes rendered:\n%s", text)
	}
	return text
}

// TestChartNotesWarnAboutTheAutoscalerCap: the notes warn when the gateway
// may take longer to shut down than the 600s of the cluster autoscaler,
// exactly when quackmux validate does, and not because of a long grace
// period alone.
func TestChartNotesWarnAboutTheAutoscalerCap(t *testing.T) {
	const warning = "When the cluster autoscaler removes a\nnode, it kills the gateway after 600s"
	cases := append([]shutdownCase{
		{"base, at the cap", []string{"--set-json", `config.server.drainTimeout="590s"`}},
		{"base, above the cap", []string{"--set-json", `config.server.drainTimeout="590.5s"`}},
		// 20s + 2s + 28s + 9m + 10s = 600s.
		{"ha, at the cap", []string{"--set", "ha.enabled=true", "--set-json", `config.ha.deregistrationDelay="28s"`}},
		{"ha, above the cap", []string{"--set", "ha.enabled=true", "--set-json", `config.ha.deregistrationDelay="29s"`}},
		{"long grace period alone", []string{"--set", "terminationGracePeriodSeconds=900"}},
	}, shutdownCases...)
	// Whether validate warns, for the cases where it matters.
	want := map[string]bool{
		"base": false, "ha": false, "base, at the cap": false, "ha, at the cap": false, "long grace period alone": false,
		"base, above the cap": true, "ha, above the cap": true, "base, drainTimeout 2h": true,
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validateConfig(t, configText(t, render(t, "quackmux", tc.args...)))
			validateWarns := strings.Contains(strings.Join(cfg.Warnings(), "\n"), "cluster autoscaler")
			notes := renderNotes(t, tc.args...)
			if got := strings.Contains(notes, warning); got != validateWarns {
				t.Errorf("the notes warn about the cap of the cluster autoscaler: %v, quackmux validate: %v (shutdown budget %s)\n%s",
					got, validateWarns, cfg.ShutdownBudget(), notes)
			}
			if w, ok := want[tc.name]; ok && validateWarns != w {
				t.Errorf("quackmux validate warns about the cap: %v, want %v", validateWarns, w)
			}
		})
	}
}

// TestChartShutdownTimeoutAlias: values that set only the deprecated
// config.server.shutdownTimeout, as charts up to 0.2.x documented, get it
// applied: the chart drops the server.drainTimeout of the shipped
// configuration, which would otherwise win. With config.server.drainTimeout
// set too, that one applies, as in the gateway.
func TestChartShutdownTimeoutAlias(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		drain      time.Duration
		deprecated bool // the warning that server.shutdownTimeout is deprecated (in use), else none about it
		ignored    bool // the warning that server.shutdownTimeout is ignored
	}{
		{"base", []string{"--set-json", `config.server.shutdownTimeout="120s"`}, 2 * time.Minute, true, false},
		{"ha", []string{"--set", "ha.enabled=true", "--set-json", `config.server.shutdownTimeout="1m"`}, time.Minute, true, false},
		{"both", []string{"--set-json", `config.server.drainTimeout="1m"`, "--set-json", `config.server.shutdownTimeout="45s"`},
			time.Minute, false, true},
		{"null", []string{"--set-json", `config.server.shutdownTimeout=null`}, 30 * time.Second, false, false},
		{"neither", nil, 30 * time.Second, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := configText(t, render(t, "quackmux", tc.args...))
			cfg := validateConfig(t, text)
			if got := cfg.Server.DrainTimeout.Duration; got != tc.drain {
				t.Errorf("the gateway drains for %s, want %s:\n%s", got, tc.drain, text)
			}
			w := strings.Join(cfg.Warnings(), "\n")
			if got := strings.Contains(w, "server.shutdownTimeout") && strings.Contains(w, "is deprecated"); got != tc.deprecated {
				t.Errorf("deprecation warning %v, want %v: %q", got, tc.deprecated, w)
			}
			if got := strings.Contains(w, "server.shutdownTimeout") && strings.Contains(w, "is ignored"); got != tc.ignored {
				t.Errorf("warning that server.shutdownTimeout is ignored %v, want %v: %q", got, tc.ignored, w)
			}
		})
	}
}
