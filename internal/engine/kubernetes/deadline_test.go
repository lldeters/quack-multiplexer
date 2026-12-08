package kubernetes

import (
	"context"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"quackmux/internal/engine"
	"quackmux/internal/metrics"
)

// deadlineNow is the fixed clock of the deadline tests.
var deadlineNow = time.Unix(1_900_000_000, 0)

// armPod arms a rendered pod the way a launch does, with a given deadline
// (also for profiles that have none by now).
func armPod(pod *corev1.Pod, deadline time.Time) *corev1.Pod {
	c := container(pod, ContainerName)
	c.Env = append(c.Env, corev1.EnvVar{Name: engine.EnvGatewayDeadlineFile, Value: deadlineFilePath})
	pod.Annotations[AnnotationGatewayDeadline] = formatDeadline(deadline)
	return pod
}

// metricValue reads a counter or gauge of the registry (labels: one
// name/value pair or none).
func metricValue(t *testing.T, m *metrics.Metrics, name string, label ...string) float64 {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, mm := range f.GetMetric() {
			if len(label) == 2 {
				found := false
				for _, l := range mm.GetLabel() {
					found = found || (l.GetName() == label[0] && l.GetValue() == label[1])
				}
				if !found {
					continue
				}
			}
			if c := mm.GetCounter(); c != nil {
				return c.GetValue()
			}
			return mm.GetGauge().GetValue()
		}
	}
	return 0
}

func (e *testEnv) annotation(t *testing.T, name string) (string, bool) {
	t.Helper()
	pod, err := e.client.CoreV1().Pods(testNamespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	v, ok := pod.Annotations[AnnotationGatewayDeadline]
	return v, ok
}

// A launch arms the pod: annotation, downward API volume (a directory, so
// that the kubelet updates the file) and the variable that names the file.
// None of it is part of the spec hash: changing engine.gatewayTimeout never
// replaces engines.
func TestLaunchArmsTheGatewayDeadline(t *testing.T) {
	e := newTestEnv(t, testConfig(t, "engine: {gatewayTimeout: 90m}\n"))
	e.p.now = func() time.Time { return deadlineNow }
	ctx := context.Background()
	req := launchRequest(e.p, userKey, false, "alice", "tok")
	if _, err := e.p.Launch(ctx, req); err != nil {
		t.Fatal(err)
	}
	pod, err := e.client.CoreV1().Pods(testNamespace).Get(ctx, req.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := pod.Annotations[AnnotationGatewayDeadline]; got != formatDeadline(deadlineNow.Add(90*time.Minute)) {
		t.Errorf("deadline annotation %q", got)
	}
	c := container(pod, ContainerName)
	if v, n := envVar(c, engine.EnvGatewayDeadlineFile); n != 1 || v.Value != "/var/run/quackmux/gateway/deadline" {
		t.Errorf("variable %+v (%d)", v, n)
	}
	var mount *corev1.VolumeMount
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].Name == deadlineVolumeName {
			mount = &c.VolumeMounts[i]
		}
	}
	if mount == nil || mount.MountPath != "/var/run/quackmux/gateway" || !mount.ReadOnly || mount.SubPath != "" {
		t.Errorf("mount %+v", mount)
	}
	var vol *corev1.Volume
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == deadlineVolumeName {
			vol = &pod.Spec.Volumes[i]
		}
	}
	if vol == nil || vol.DownwardAPI == nil || len(vol.DownwardAPI.Items) != 1 ||
		vol.DownwardAPI.Items[0].Path != "deadline" ||
		vol.DownwardAPI.Items[0].FieldRef.FieldPath != "metadata.annotations['quackmux.io/gateway-deadline']" {
		t.Fatalf("volume %+v", vol)
	}
	if !armable(pod) {
		t.Error("a launched pod must be armable")
	}

	// Same spec hash without a deadline; the pod is not armed then.
	off := newTestEnv(t, testConfig(t, "engine: {gatewayTimeout: \"0\"}\n"))
	prof := off.p.cfg.Profiles["default"]
	if off.p.SpecHash("default", prof) != req.SpecHash {
		t.Error("the gateway deadline changes the spec hash")
	}
	req = launchRequest(off.p, userKey, false, "alice", "tok")
	if _, err := off.p.Launch(ctx, req); err != nil {
		t.Fatal(err)
	}
	pod, err = off.client.CoreV1().Pods(testNamespace).Get(ctx, req.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, armed, _ := podDeadline(pod); armed || armable(pod) {
		t.Errorf("pod armed without a deadline: %v", pod.Annotations)
	}
}

// A pod template that mounts something at the deadline directory is
// refused while the profile has a deadline; a volume that only shares the
// name is renamed around.
func TestGatewayDeadlineMountConflicts(t *testing.T) {
	const tmpl = `
profiles:
  default:
    gatewayTimeout: %s
    podTemplate:
      spec:
        containers:
          - name: engine
            volumeMounts: [{name: x, mountPath: %s}]
        volumes: [{name: x, emptyDir: {}}]
`
	for _, dir := range []string{"/var/run/quackmux/gateway", "/var/run/quackmux/gateway/sub/", "/var/run/quackmux/gateway/deadline"} {
		cfg := testConfig(t, strings.Replace(strings.Replace(tmpl, "%s", "2h", 1), "%s", dir, 1))
		if _, err := New(cfg, fake.NewSimpleClientset(), nil); err == nil || !strings.Contains(err.Error(), "gateway deadline") {
			t.Errorf("mount at %s: %v", dir, err)
		}
		cfg = testConfig(t, strings.Replace(strings.Replace(tmpl, "%s", `"0"`, 1), "%s", dir, 1))
		if _, err := New(cfg, fake.NewSimpleClientset(), nil); err != nil {
			t.Errorf("mount at %s without a deadline: %v", dir, err)
		}
	}
	// The parent directory is fine (Kubernetes nests the mounts).
	cfg := testConfig(t, strings.Replace(strings.Replace(tmpl, "%s", "2h", 1), "%s", "/var/run/quackmux", 1))
	if _, err := New(cfg, fake.NewSimpleClientset(), nil); err != nil {
		t.Errorf("mount at the parent: %v", err)
	}

	cfg = testConfig(t, `
profiles:
  default:
    podTemplate:
      spec:
        containers:
          - name: engine
            volumeMounts: [{name: quackmux-gateway, mountPath: /opt/mine}]
        volumes: [{name: quackmux-gateway, emptyDir: {}}]
`)
	e := newTestEnv(t, cfg)
	req := launchRequest(e.p, userKey, false, "alice", "tok")
	if _, err := e.p.Launch(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	pod, err := e.client.CoreV1().Pods(testNamespace).Get(context.Background(), req.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, v := range pod.Spec.Volumes {
		if names[v.Name] {
			t.Errorf("volume %s twice", v.Name)
		}
		names[v.Name] = true
	}
	if !names["quackmux-gateway-2"] {
		t.Errorf("volumes %v", names)
	}
}

// One round renews armed pods, skips pods launched without the deadline
// file and pods that ended, leaves expired pods alone and disarms pods of
// profiles whose deadline was switched off.
func TestRenewDeadlines(t *testing.T) {
	cfg := testConfig(t, "engine: {gatewayTimeout: 1h}\nprofiles: {default: {}, nodl: {gatewayTimeout: \"0\"}}\n")
	e := newTestEnv(t, cfg)
	e.p.now = func() time.Time { return deadlineNow }
	e.p.deadlineFirstDelay = time.Hour
	m := metrics.New()
	e.p.SetMetrics(m)

	pod := func(name, owner, profile string) *corev1.Pod {
		p, s := e.enginePod(name, engine.Key{ShareLevel: engine.ShareUser, Owner: owner, Subdomain: "default", Profile: profile},
			false, "tok")
		e.add(t, s)
		return p
	}
	fresh := armPod(pod("quack-user-alice-aaaaa", "alice", "default"), deadlineNow.Add(50*time.Minute))
	late := armPod(pod("quack-user-bob-bbbbb", "bob", "default"), deadlineNow.Add(10*time.Minute))
	old := pod("quack-user-carol-ccccc", "carol", "default") // launched without the deadline file
	expired := armPod(pod("quack-user-dave-ddddd", "dave", "default"), deadlineNow.Add(-time.Minute))
	switchedOff := armPod(pod("quack-user-erin-eeeee", "erin", "nodl"), deadlineNow.Add(30*time.Minute))
	ended := armPod(pod("quack-user-fred-fffff", "fred", "default"), deadlineNow.Add(5*time.Minute))
	ended.Status.Phase = corev1.PodSucceeded
	e.add(t, fresh, late, old, expired, switchedOff, ended)
	ctx := e.start(t)

	e.p.deadlineRounds = 1 // a round as leader ran before
	if !e.p.renewDeadlines(ctx) {
		t.Fatal("the round did not run")
	}
	renewed := formatDeadline(deadlineNow.Add(time.Hour))
	for name, want := range map[string]string{
		fresh.Name: renewed, late.Name: renewed, expired.Name: formatDeadline(deadlineNow.Add(-time.Minute)),
		ended.Name: formatDeadline(deadlineNow.Add(5 * time.Minute)),
	} {
		if got, _ := e.annotation(t, name); got != want {
			t.Errorf("%s: deadline %q, want %q", name, got, want)
		}
	}
	for _, name := range []string{old.Name, switchedOff.Name} {
		if v, ok := e.annotation(t, name); ok {
			t.Errorf("%s: deadline %q, want none", name, v)
		}
	}
	for result, want := range map[string]float64{"ok": 2, "expired": 1, "disarmed": 1, "failed": 0, "not_found": 0} {
		if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", result); got != want {
			t.Errorf("renewals %s: %v, want %v", result, got, want)
		}
	}
	if got := metricValue(t, m, "quackmux_engine_deadline_min_remaining_seconds"); got != 600 {
		t.Errorf("min remaining %v, want 600", got)
	}
	if logs := e.logs.String(); !strings.Contains(logs, "engine deadlines were not renewed for more than half") ||
		!strings.Contains(logs, "first="+late.Name) {
		t.Errorf("no error about the late renewal:\n%s", logs)
	}

	// A disarmed pod stays disarmed, and nothing is armed any more.
	if !e.p.renewDeadlines(ctx) {
		t.Fatal("the second round did not run")
	}
	if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", "disarmed"); got != 1 {
		t.Errorf("disarmed %v after the second round", got)
	}
	// The expired engine still runs (an image without the deadline check):
	// counted once, not in every round.
	if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", "expired"); got != 1 {
		t.Errorf("expired %v after the second round, want 1", got)
	}
}

func TestRenewDeadlinesFirstRoundIsNotLate(t *testing.T) {
	// After a restart with a raised timeout every deadline is less than
	// half of the new timeout away; the first round as leader renews them
	// and reports nothing.
	cfg := testConfig(t, "engine: {gatewayTimeout: 6h}\n")
	e := newTestEnv(t, cfg)
	e.p.now = func() time.Time { return deadlineNow }
	e.p.deadlineFirstDelay = time.Hour
	p, sec := e.enginePod("quack-user-alice-aaaaa",
		engine.Key{ShareLevel: engine.ShareUser, Owner: "alice", Subdomain: "default", Profile: "default"}, false, "tok")
	e.add(t, sec, armPod(p, deadlineNow.Add(110*time.Minute)))
	ctx := e.start(t)

	if !e.p.renewDeadlines(ctx) {
		t.Fatal("the round did not run")
	}
	if logs := e.logs.String(); strings.Contains(logs, "not renewed for more than half") {
		t.Errorf("first round reported a late renewal:\n%s", logs)
	}
	if got, _ := e.annotation(t, p.Name); got != formatDeadline(deadlineNow.Add(6*time.Hour)) {
		t.Errorf("deadline %q after the first round", got)
	}
	if e.p.deadlineRounds != 1 {
		t.Errorf("deadlineRounds %d, want 1", e.p.deadlineRounds)
	}
}

// The loop renews right after the cache sync: a gateway that comes back
// after a long outage saves the engines that have not stopped yet.
func TestDeadlineLoopRenewsAtStart(t *testing.T) {
	e := newTestEnv(t, testConfig(t, ""))
	e.p.now = func() time.Time { return deadlineNow }
	p, s := e.enginePod("quack-user-alice-aaaaa", userKey, false, "tok")
	e.add(t, armPod(p, deadlineNow.Add(2*time.Minute)), s)
	e.start(t)
	want := formatDeadline(deadlineNow.Add(2 * time.Hour))
	waitFor(t, "the renewal at start", func() bool {
		got, _ := e.annotation(t, p.Name)
		return got == want
	})
}

// Renewals of a pod that is gone count as not_found; requests the API
// server refuses as failed (retried next round).
func TestRenewDeadlineErrors(t *testing.T) {
	e := newTestEnv(t, testConfig(t, ""))
	e.p.now = func() time.Time { return deadlineNow }
	e.p.deadlineFirstDelay = time.Hour
	m := metrics.New()
	e.p.SetMetrics(m)
	p, s := e.enginePod("quack-user-alice-aaaaa", userKey, false, "tok")
	e.add(t, armPod(p, deadlineNow.Add(time.Hour)), s)
	ctx := e.start(t)

	e.p.SetDeadlineClient(fake.NewSimpleClientset()) // knows no pods
	if !e.p.renewDeadlines(ctx) {
		t.Fatal("the round did not run")
	}
	if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", "not_found"); got != 1 {
		t.Errorf("not_found %v", got)
	}

	refusing := fake.NewSimpleClientset()
	refusing.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, context.DeadlineExceeded
	})
	e.p.SetDeadlineClient(refusing)
	if !e.p.renewDeadlines(ctx) {
		t.Fatal("the round did not run")
	}
	if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", "failed"); got != 1 {
		t.Errorf("failed %v", got)
	}
	if !strings.Contains(e.logs.String(), "renewing the gateway deadline of an engine failed") {
		t.Error("no warning about the failed renewal")
	}
}

// Only the leader renews: a replica without a fresh lease skips the round
// (and publishes no remaining time); a round that loses the lease breaks
// off, also when the fenced transport refuses a request.
func TestRenewDeadlinesOnlyAsLeader(t *testing.T) {
	e := newTestEnv(t, testConfig(t, ""))
	e.p.now = func() time.Time { return deadlineNow }
	e.p.deadlineFirstDelay = time.Hour
	m := metrics.New()
	e.p.SetMetrics(m)
	p1, s1 := e.enginePod("quack-user-alice-aaaaa", userKey, false, "tok")
	p2, s2 := e.enginePod("quack-user-bob-bbbbb", keyFor("bob"), false, "tok")
	before := formatDeadline(deadlineNow.Add(time.Hour))
	e.add(t, armPod(p1, deadlineNow.Add(time.Hour)), s1, armPod(p2, deadlineNow.Add(time.Hour)), s2)
	var leader atomic.Bool
	e.p.SetFence(leader.Load)
	ctx := e.start(t)

	if e.p.renewDeadlines(ctx) {
		t.Error("a follower ran the round")
	}
	if got := metricValue(t, m, "quackmux_engine_deadline_min_remaining_seconds"); !math.IsNaN(got) {
		t.Errorf("a follower publishes min remaining %v", got)
	}

	var checks atomic.Int32
	e.p.SetFence(func() bool { return checks.Add(1) == 1 }) // lost after the first check
	if e.p.renewDeadlines(ctx) {
		t.Error("the round did not break off")
	}

	leader.Store(true)
	e.p.SetFence(leader.Load)
	refusing := fake.NewSimpleClientset()
	refusing.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, engine.ErrNotLeader
	})
	e.p.SetDeadlineClient(refusing)
	if e.p.renewDeadlines(ctx) {
		t.Error("the round did not break off on ErrNotLeader")
	}
	for _, name := range []string{p1.Name, p2.Name} {
		if got, _ := e.annotation(t, name); got != before {
			t.Errorf("%s renewed without the lease: %s", name, got)
		}
	}
	for _, result := range []string{"ok", "failed"} {
		if got := metricValue(t, m, "quackmux_engine_deadline_renewals_total", "result", result); got != 0 {
			t.Errorf("%s counted without the lease: %v", result, got)
		}
	}
}

// An engine whose deadline passed is failed for the manager (it stops
// itself, and takes no new sessions), whatever the pod's phase says.
func TestExpiredEngineIsFailed(t *testing.T) {
	e := newTestEnv(t, testConfig(t, ""))
	e.p.now = func() time.Time { return deadlineNow }
	e.p.deadlineFirstDelay = time.Hour
	expired, s1 := e.enginePod("quack-user-alice-aaaaa", userKey, false, "tok")
	armPod(expired, deadlineNow.Add(-time.Second))
	expired.Status = readyStatus("10.0.0.1")
	alive, s2 := e.enginePod("quack-user-bob-bbbbb", keyFor("bob"), false, "tok")
	armPod(alive, deadlineNow.Add(time.Minute))
	alive.Status = readyStatus("10.0.0.2")
	e.add(t, expired, s1, alive, s2)
	ctx := e.start(t)
	list, err := e.p.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]engine.Instance{}
	for _, inst := range list {
		seen[inst.ID] = inst
	}
	if inst := seen[expired.Name]; inst.Phase != engine.PhaseFailed || inst.Endpoint != "" ||
		!strings.Contains(inst.Message, engine.GatewayDeadlinePassed) {
		t.Errorf("expired engine %+v", inst)
	}
	if inst := seen[alive.Name]; inst.Phase != engine.PhaseReady {
		t.Errorf("engine with time left %+v", inst)
	}
}

// The deadlines are wall-clock times that engines compare with their
// nodes' clocks: a gateway whose clock is off warns (once).
func TestCheckClockWarnsOnce(t *testing.T) {
	e := newTestEnv(t, testConfig(t, ""))
	e.p.now = func() time.Time { return deadlineNow }
	pod, _ := e.enginePod("quack-user-alice-aaaaa", userKey, false, "tok")
	pod.CreationTimestamp = metav1.NewTime(deadlineNow.Add(-30 * time.Second))
	e.p.checkClock(pod)
	if strings.Contains(e.logs.String(), "clock differs") {
		t.Fatal("warned about a skew below a minute")
	}
	pod.CreationTimestamp = metav1.NewTime(deadlineNow.Add(5 * time.Minute))
	e.p.checkClock(pod)
	e.p.checkClock(pod)
	if n := strings.Count(e.logs.String(), "clock differs"); n != 1 {
		t.Errorf("%d warnings, want 1", n)
	}
}
