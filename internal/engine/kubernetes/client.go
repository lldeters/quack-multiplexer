package kubernetes

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	kclient "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"quackmux/internal/config"
)

// serviceAccountNamespaceFile holds the namespace of the pod the gateway runs in.
const serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// userAgent identifies the gateway at the API server.
const userAgent = "quackmux"

// NewClient creates the Kubernetes client of the engine provider. Without
// cfg.Kubeconfig the in-cluster configuration (service account) is used,
// otherwise the given kubeconfig file. QPS and Burst are taken from the
// configuration. The client checks the fence of a request when it is sent
// (fence.go). The returned rest.Config is for further clients, which get a
// rate limiter of their own (NewClientForConfig).
func NewClient(cfg config.KubernetesProviderConfig) (kclient.Interface, *rest.Config, error) {
	var (
		rc  *rest.Config
		err error
	)
	if cfg.Kubeconfig == "" {
		rc, err = rest.InClusterConfig()
		if err != nil {
			if errors.Is(err, rest.ErrNotInCluster) {
				return nil, nil, fmt.Errorf("kubernetes: not running in a cluster; set provider.kubernetes.kubeconfig: %w", err)
			}
			return nil, nil, fmt.Errorf("kubernetes: in-cluster configuration: %w", err)
		}
	} else {
		path, perr := expandHome(cfg.Kubeconfig)
		if perr != nil {
			return nil, nil, fmt.Errorf("kubernetes: kubeconfig %q: %w", cfg.Kubeconfig, perr)
		}
		rc, err = clientcmd.BuildConfigFromFlags("", path)
		if err != nil {
			return nil, nil, fmt.Errorf("kubernetes: load kubeconfig %q: %w", path, err)
		}
	}
	if cfg.QPS > 0 {
		rc.QPS = cfg.QPS
	}
	if cfg.Burst > 0 {
		rc.Burst = cfg.Burst
	}
	if rc.UserAgent == "" {
		rc.UserAgent = userAgent
	}
	client, err := kclient.NewForConfig(fencedConfig(rc))
	if err != nil {
		return nil, nil, fmt.Errorf("kubernetes: create client: %w", err)
	}
	return client, rc, nil
}

// NewClientForConfig creates another client from the rest.Config returned
// by NewClient. It has a rate limiter of its own (QPS and Burst as
// configured): leader election uses one, so that a burst of engine launches
// cannot hold back the renewals of its lease past ha.renewDeadline.
func NewClientForConfig(rc *rest.Config) (kclient.Interface, error) {
	client, err := kclient.NewForConfig(rest.CopyConfig(rc))
	if err != nil {
		return nil, fmt.Errorf("kubernetes: create client: %w", err)
	}
	return client, nil
}

// NewDeadlineClient creates the client that renews the gateway deadlines of
// engine pods (Provider.SetDeadlineClient) from the rest.Config returned by
// NewClient: a rate limiter of its own with a low rate, so that a round over
// many engines paces itself and never holds back launches, and the HA fence
// like the engine client.
func NewDeadlineClient(rc *rest.Config) (kclient.Interface, error) {
	c := rest.CopyConfig(rc)
	c.QPS, c.Burst = deadlineRenewQPS, deadlineRenewBurst
	client, err := kclient.NewForConfig(fencedConfig(c))
	if err != nil {
		return nil, fmt.Errorf("kubernetes: create client: %w", err)
	}
	return client, nil
}

// expandHome resolves a leading "~/" (kubeconfig paths are often written so).
func expandHome(path string) (string, error) {
	if path != "~" && !strings.HasPrefix(path, "~/") && !strings.HasPrefix(path, `~\`) {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, path[1:]), nil
}

// resolveNamespace picks the namespace for engine pods: the configured one,
// else $POD_NAMESPACE, else the namespace of the gateway's service account,
// else "default".
func resolveNamespace(configured string, getenv func(string) string, readFile func(string) ([]byte, error)) string {
	if ns := strings.TrimSpace(configured); ns != "" {
		return ns
	}
	if ns := strings.TrimSpace(getenv("POD_NAMESPACE")); ns != "" {
		return ns
	}
	if b, err := readFile(serviceAccountNamespaceFile); err == nil {
		if ns := strings.TrimSpace(string(b)); ns != "" {
			return ns
		}
	}
	return "default"
}
