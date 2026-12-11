package kubernetes

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"quackmux/internal/config"
	"quackmux/internal/engine"
)

const sizedYAML = `profiles:
  default:
    settings: {memory_limit: 3GB, threads: "2", max_temp_directory_size: 8GiB}
    resources:
      requests: {cpu: "1", memory: 4Gi, ephemeral-storage: 1Gi}
      limits: {memory: 4Gi, ephemeral-storage: 10Gi}
    sizing:
      memory: {min: 1Gi, max: 64Gi, step: 1Gi}
      cpu: {max: "16"}
`

func TestSizedPod(t *testing.T) {
	cfg := testConfig(t, sizedYAML)
	e := newTestEnv(t, cfg) // New renders the smallest and the largest size
	size := config.Size{MemoryBytes: 16 << 30, CPUMilli: 4000}
	key := userKey
	key.Size = size.String()
	prof, err := cfg.SizedProfile("default", size)
	if err != nil {
		t.Fatal(err)
	}
	hash := e.p.SpecHash("default", prof)
	if hash == e.p.SpecHash("default", cfg.Profiles["default"]) {
		t.Fatal("a size must change the spec hash")
	}
	pod := e.p.pod(podInput{
		Name: "quack-user-alice-abcde", Key: key, User: "alice", ProfileName: "default", Profile: prof, SpecHash: hash,
	})
	if pod.Labels[LabelProfile] != "default" || pod.Labels[LabelKeyHash] != key.Hash() ||
		pod.Annotations[AnnotationKey] != "USER/alice/default/default;cpu=4,memory=16Gi#0" ||
		pod.Annotations[AnnotationProfile] != "default" {
		t.Errorf("labels %v annotations %v", pod.Labels, pod.Annotations)
	}
	c := pod.Spec.Containers[engineContainer(&pod.Spec)]
	for name, want := range map[string]string{
		"requests.cpu": "4", "requests.memory": "16Gi", "limits.memory": "16Gi",
		"limits.ephemeral-storage": "34Gi", "requests.ephemeral-storage": "1Gi",
	} {
		list, res, _ := strings.Cut(name, ".")
		rl := c.Resources.Requests
		if list == "limits" {
			rl = c.Resources.Limits
		}
		if q := rl[corev1.ResourceName(res)]; q.String() != want {
			t.Errorf("%s = %s, want %s", name, q.String(), want)
		}
	}
	sql := string(e.p.secret(pod.Name, "t", prof).Data[initSQLDataKey])
	for _, want := range []string{"SET memory_limit = '11445MiB';", "SET threads = '8';", "SET max_temp_directory_size = '32768MiB';"} {
		if !strings.Contains(sql, want) {
			t.Errorf("init SQL lacks %q:\n%s", want, sql)
		}
	}

	// A restarted gateway finds the size in the key annotation.
	pod.Status = readyStatus("10.0.0.8")
	inst, err := instanceFromPod(pod)
	if err != nil || inst.Key != key || inst.ProfileName != "default" || inst.SpecHash != hash {
		t.Fatalf("instance %+v %v", inst, err)
	}
	if _, err := engine.ParseKey(pod.Annotations[AnnotationKey]); err != nil {
		t.Fatal(err)
	}
}

func TestNewChecksSizedProfiles(t *testing.T) {
	// New renders the smallest and the largest size of a profile with
	// sizing, too: an invalid label shows up for each of them.
	cfg := testConfig(t, sizedYAML+"    labels: {ok: 'not a valid value'}\n")
	_, err := New(cfg, fake.NewSimpleClientset(), nil)
	if err == nil {
		t.Fatal("New accepted an invalid label")
	}
	for _, want := range []string{"size cpu=250m,memory=1Gi: ", "size cpu=16,memory=64Gi: "} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if _, err := New(testConfig(t, sizedYAML), fake.NewSimpleClientset(), nil); err != nil {
		t.Fatalf("New: %v", err)
	}
}
