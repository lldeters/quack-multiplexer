package kubernetes

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"quackmux/internal/engine"
)

// A launched engine carries its client_id (loop protection, see
// engine.ClientIDPrefix). Values of the variable from the profile or the pod
// template are dropped, and the spec hash does not depend on it: a gateway
// that introduces it replaces no running engines.
func TestLaunchSetsTheClientID(t *testing.T) {
	ctx := context.Background()
	plain := newTestEnv(t, testConfig(t, ""))
	e := newTestEnv(t, testConfig(t, `
profiles:
  default:
    env:
      - {name: QUACK_CLIENT_ID, value: from-the-profile}
    podTemplate:
      spec:
        containers:
          - name: engine
            env:
              - {name: QUACK_CLIENT_ID, value: from-the-template}
`))
	req := launchRequest(e.p, userKey, false, "alice", "tok")
	if req.SpecHash != plain.p.SpecHash("default", plain.p.cfg.Profiles["default"]) {
		t.Error("a QUACK_CLIENT_ID of the profile or the template changes the spec hash")
	}
	if _, err := e.p.Launch(ctx, req); err != nil {
		t.Fatal(err)
	}
	pod, err := e.client.CoreV1().Pods(testNamespace).Get(ctx, req.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c := container(pod, ContainerName)
	if v, n := envVar(c, engine.EnvQuackClientID); n != 1 || v.Value != "quackmux-engine:"+req.ID || v.ValueFrom != nil {
		t.Fatalf("variable %+v (%d times), want quackmux-engine:%s", v, n, req.ID)
	}
	// First, like the other contract variables, so that profile variables
	// can reference it.
	if c.Env[0].Name != engine.EnvQuackClientID {
		t.Errorf("the first variable is %s, want %s", c.Env[0].Name, engine.EnvQuackClientID)
	}
	if id, ok := engine.EngineOfClientID(engine.ClientID(req.ID)); !ok || id != req.ID {
		t.Fatalf("EngineOfClientID(ClientID(%q)) = %q, %v", req.ID, id, ok)
	}

	// The pod rendered for the spec hash has no client_id.
	hashed := e.p.pod(podInput{Name: placeholderName, Key: placeholderKey, User: placeholderUser,
		ProfileName: "default", Profile: e.p.cfg.Profiles["default"]})
	if _, n := envVar(container(hashed, ContainerName), engine.EnvQuackClientID); n != 0 {
		t.Fatal("the pod rendered for the spec hash has a client_id")
	}
}
