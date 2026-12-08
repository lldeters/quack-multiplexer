package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kclient "k8s.io/client-go/kubernetes"

	"quackmux/internal/config"
	"quackmux/internal/engine"
)

// The gateway deadline (engine.gatewayTimeout) lets engine pods stop
// themselves once no gateway manages them any more: after an uninstall,
// while the gateway is scaled to zero or crash-looping. Nothing else ends an
// engine then (engine.maxLifetime and with it activeDeadlineSeconds is off by
// default), and after an uninstall it runs without the NetworkPolicies.
//
// A pod is armed when it carries the annotation quackmux.io/gateway-deadline:
// the Unix time by which a gateway promises to renew it. A downward API
// volume shows the annotation to the engine as a file
// (QUACKMUX_GATEWAY_DEADLINE_FILE); the kubelet updates the file when the
// annotation changes. The engine image's entrypoint checks the file every
// 30s and stops DuckDB gracefully once the deadline has passed. The leader
// renews every armed pod of its instance every GatewayRenewInterval and
// removes the annotation (disarms) when the deadline is switched off, so
// that switching it off can never leave engines that stop later. Only pods
// launched with the volume can be armed: annotation, volume and variable
// are added at launch, outside the spec hash, so that changing the
// deadline never replaces engines.
//
// No network path from engines to the gateway, no credentials in engines:
// the file is read-only, and only the entrypoint (bash) reads it, also in
// hardened engines.

const (
	// AnnotationGatewayDeadline holds the gateway deadline of an armed pod
	// (Unix seconds).
	AnnotationGatewayDeadline = "quackmux.io/gateway-deadline"

	deadlineVolumeName = "quackmux-gateway"
	// deadlineMountPath is mounted as a directory: a downward API file
	// mounted with subPath would never be updated.
	deadlineMountPath = "/var/run/quackmux/gateway"
	deadlineFileName  = "deadline"

	// deadlineRenewQPS and deadlineRenewBurst limit the client that renews
	// deadlines, so that a round over many engines paces itself instead of
	// holding back launches (they use the engine client's limiter).
	deadlineRenewQPS   = 5
	deadlineRenewBurst = 10

	// disarmOnlyInterval is the period of the renewal loop when no profile
	// uses a deadline: it only disarms pods armed earlier.
	disarmOnlyInterval = 10 * time.Minute
	// followerRetryInterval is the period of the renewal loop while this
	// replica is not the leader: a new leader renews soon after taking over.
	followerRetryInterval = 15 * time.Second
)

// deadlineFilePath is the file the engine reads.
var deadlineFilePath = path.Join(deadlineMountPath, deadlineFileName)

// Renewal results (metric quackmux_engine_deadline_renewals_total).
const (
	renewOK       = "ok"
	renewFailed   = "failed"
	renewNotFound = "not_found"
	renewDisarmed = "disarmed"
	renewExpired  = "expired"
)

// gatewayTimeout returns the deadline of a profile's engines (0: none).
func (r *renderer) gatewayTimeout(profileName string) time.Duration {
	return r.cfg.EngineGatewayTimeout(profileName)
}

// armDeadline arms a pod about to be launched: the annotation with the
// first deadline, the downward API volume and the variable that names the
// file. No-op when the profile has no deadline.
func (r *renderer) armDeadline(pod *corev1.Pod, profileName string, now time.Time) {
	d := r.gatewayTimeout(profileName)
	if d <= 0 {
		return
	}
	pod.Annotations = mergeMaps(pod.Annotations, map[string]string{
		AnnotationGatewayDeadline: formatDeadline(now.Add(d)),
	})
	spec := &pod.Spec
	c := &spec.Containers[engineContainer(spec)]
	name := deadlineVolumeName
	for i := 2; hasVolume(spec.Volumes, name); i++ {
		name = deadlineVolumeName + "-" + strconv.Itoa(i)
	}
	mode := int32(0o444)
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
			DefaultMode: &mode,
			Items: []corev1.DownwardAPIVolumeFile{{
				Path:     deadlineFileName,
				FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.annotations['" + AnnotationGatewayDeadline + "']"},
			}},
		}},
	})
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: deadlineMountPath, ReadOnly: true})
	c.Env = append(c.Env, corev1.EnvVar{Name: engine.EnvGatewayDeadlineFile, Value: deadlineFilePath})
}

// checkDeadlineMount reports a pod template that mounts something at or
// below the deadline directory of an armed engine (the API server would
// reject the pod, or the engine would read the wrong file).
func checkDeadlineMount(spec *corev1.PodSpec) error {
	c := &spec.Containers[engineContainer(spec)]
	for _, m := range c.VolumeMounts {
		p := path.Clean(m.MountPath)
		if p == deadlineMountPath || strings.HasPrefix(p, deadlineMountPath+"/") {
			return fmt.Errorf("the engine container mounts %s, which the gateway deadline (engine.gatewayTimeout) uses", m.MountPath)
		}
	}
	return nil
}

func formatDeadline(t time.Time) string { return strconv.FormatInt(t.Unix(), 10) }

// podDeadline returns the deadline of a pod and whether the pod is armed
// (carries the annotation); ok is false for an armed pod whose value is not
// a time.
func podDeadline(pod *corev1.Pod) (deadline time.Time, armed, ok bool) {
	v, armed := pod.Annotations[AnnotationGatewayDeadline]
	if !armed {
		return time.Time{}, false, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n <= 0 {
		return time.Time{}, true, false
	}
	return time.Unix(n, 0), true, true
}

// armable reports whether a pod was launched with the deadline file: only
// then may the gateway arm it (again).
func armable(pod *corev1.Pod) bool {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name != ContainerName {
			continue
		}
		for _, e := range c.Env {
			if e.Name == engine.EnvGatewayDeadlineFile && e.Value != "" {
				return true
			}
		}
	}
	return false
}

// expiredMessage is the Message of an engine whose deadline passed. The
// manager counts engines that ended so as "expired" (it looks for
// engine.GatewayDeadlinePassed).
func expiredMessage(deadline time.Time) string {
	return fmt.Sprintf("%s at %s: no gateway renewed it, the engine stops itself", engine.GatewayDeadlinePassed,
		deadline.UTC().Format(time.RFC3339))
}

// SetFence sets the HA fence of the gateway's own background writes
// (deadline renewals): they are sent only while it reports true. Call it
// before Run; nil (the default) means no HA.
func (p *Provider) SetFence(fence func() bool) { p.fence = fence }

// SetDeadlineClient sets the client that renews the gateway deadlines (by
// default the engine client). See NewDeadlineClient. Call it before Run.
func (p *Provider) SetDeadlineClient(c kclient.Interface) {
	if c != nil {
		p.deadlineClient = c
	}
}

// deadlineInterval is the period of the renewal loop: the shortest renewal
// interval of the deadlines in use.
func (p *Provider) deadlineInterval() time.Duration {
	ds := p.cfg.GatewayTimeouts()
	if len(ds) == 0 {
		return disarmOnlyInterval
	}
	return config.GatewayRenewInterval(ds[0])
}

// deadlineLoop renews (and disarms) the deadlines of the instance's engine
// pods: at once, then every deadlineInterval.
func (p *Provider) deadlineLoop(ctx context.Context) {
	every := p.deadlineInterval()
	if ds := p.cfg.GatewayTimeouts(); len(ds) > 0 {
		p.log.Info("engines stop themselves when no gateway renews their deadline", "gatewayTimeout",
			p.cfg.Engine.GatewayTimeout.Duration, "renewEvery", every)
	}
	t := time.NewTimer(p.deadlineFirstDelay)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// Rounds start every interval, however long a round takes: a
			// pod is renewed at least once per interval plus the duration
			// of one round.
			began := time.Now()
			if p.renewDeadlines(ctx) {
				took := time.Since(began)
				if took > every {
					p.log.Warn("a deadline renewal round took longer than the renewal interval: engines with a short "+
						"engine.gatewayTimeout may stop themselves", "took", took.Round(time.Second), "renewEvery", every)
				}
				t.Reset(max(every-took, 0))
			} else {
				t.Reset(min(every, followerRetryInterval))
			}
		}
	}
}

// renewDeadlines runs one round over the cached engine pods of the
// instance. Pods are renewed one after the other through the deadline
// client, whose rate limiter paces the round. It returns false when the
// round did not run (or broke off) because this replica is not the leader.
func (p *Provider) renewDeadlines(ctx context.Context) bool {
	lister := p.podLister()
	if lister == nil {
		return true
	}
	if p.fence != nil && !p.fence() {
		p.setMinRemaining(math.Inf(1)) // the leader publishes it
		p.deadlineRounds = 0
		return false
	}
	pods, err := lister.Pods(p.namespace).List(p.selector)
	if err != nil {
		p.log.Warn("listing engine pods for the deadline renewal failed", "err", err)
		return true
	}
	var (
		minRemaining = math.Inf(1)
		late         []string
		failed       int
		expired      = make(map[types.UID]bool)
	)
	for _, pod := range pods {
		if ctx.Err() != nil {
			return true
		}
		if !p.owns(pod) || pod.DeletionTimestamp != nil ||
			pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		inst, err := instanceFromPod(pod)
		if err != nil {
			continue // ignored by the manager as well
		}
		timeout := p.gatewayTimeout(inst.ProfileName)
		deadline, armed, valid := podDeadline(pod)
		now := p.now()
		var result string
		switch {
		case timeout <= 0:
			if !armed {
				continue
			}
			result = p.patchDeadline(ctx, pod, nil)
		case !armable(pod):
			continue // launched without the deadline file
		case valid && !deadline.After(now):
			// Stopping or about to: renewing now would race with its
			// shutdown. resolve reports it as failed. Counted once per pod:
			// an image without the deadline check keeps running.
			expired[pod.UID] = true
			if p.expiredPods[pod.UID] {
				continue
			}
			result = renewExpired
		default:
			if valid {
				remaining := deadline.Sub(now)
				minRemaining = min(minRemaining, remaining.Seconds())
				// Not in the first round as leader: the timeout may have
				// been raised since the deadline was set.
				if remaining < timeout/2 && p.deadlineRounds > 0 {
					late = append(late, pod.Name)
				}
			}
			v := formatDeadline(now.Add(timeout))
			result = p.patchDeadline(ctx, pod, &v)
		}
		if result == "" {
			p.setMinRemaining(math.Inf(1))
			p.deadlineRounds = 0
			return false // no longer the leader
		}
		if result == renewFailed {
			failed++
		}
		p.countRenewal(result)
	}
	p.setMinRemaining(minRemaining)
	p.expiredPods = expired
	p.deadlineRounds++
	if len(late) > 0 {
		p.log.Error("engine deadlines were not renewed for more than half of engine.gatewayTimeout: the engines stop "+
			"themselves unless the renewals succeed again (Kubernetes API, RBAC pods patch)", "engines", len(late),
			"first", late[0], "failedNow", failed)
	}
	return true
}

// patchDeadline sets (value != nil) or removes the deadline annotation of a
// pod. It returns the result for the metric, or "" when the HA fence
// refused the request.
func (p *Provider) patchDeadline(ctx context.Context, pod *corev1.Pod, value *string) string {
	var v any
	if value != nil {
		v = *value
	}
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": map[string]any{AnnotationGatewayDeadline: v},
	}})
	if err != nil {
		return renewFailed
	}
	pctx, cancel := context.WithTimeout(withFence(ctx, p.fence), apiTimeout)
	defer cancel()
	if p.fence != nil && !p.fence() {
		return ""
	}
	_, err = p.deadlineClient.CoreV1().Pods(p.namespace).Patch(pctx, pod.Name, types.MergePatchType, body,
		metav1.PatchOptions{FieldManager: eventComponent})
	switch {
	case err == nil:
		if value == nil {
			p.log.Info("disarmed the gateway deadline of an engine (engine.gatewayTimeout is 0 for its profile)",
				"engine", pod.Name)
			return renewDisarmed
		}
		return renewOK
	case errors.Is(err, engine.ErrNotLeader):
		return ""
	case apierrors.IsNotFound(err):
		return renewNotFound
	default:
		if ctx.Err() == nil {
			p.log.Warn("renewing the gateway deadline of an engine failed; retrying next round", "engine", pod.Name,
				"err", err)
		}
		return renewFailed
	}
}

func (p *Provider) countRenewal(result string) {
	if p.metrics != nil {
		p.metrics.EngineDeadlineRenewals.WithLabelValues(result).Inc()
	}
}

// setMinRemaining publishes the shortest time an armed engine had left at
// the start of its renewal (NaN without armed engines).
func (p *Provider) setMinRemaining(seconds float64) {
	if p.metrics == nil {
		return
	}
	if math.IsInf(seconds, 1) {
		seconds = math.NaN()
	}
	p.metrics.EngineDeadlineMinRemaining.Set(seconds)
}

// maxClockSkew is how far the gateway's clock may differ from the API
// server's before checkClock warns: deadlines are wall-clock times that the
// engines compare with their nodes' clocks.
const maxClockSkew = time.Minute

// checkClock warns once when the creation time of a pod the gateway just
// created (the API server's clock) is far from the gateway's own clock.
func (p *Provider) checkClock(pod *corev1.Pod) {
	if pod == nil || pod.CreationTimestamp.IsZero() || p.gatewayTimeout(pod.Annotations[AnnotationProfile]) <= 0 {
		return
	}
	skew := p.now().Sub(pod.CreationTimestamp.Time)
	if skew < -maxClockSkew || skew > maxClockSkew+apiTimeout {
		p.clockWarned.Do(func() {
			p.log.Warn("the gateway's clock differs from the API server's: engine deadlines (engine.gatewayTimeout) are "+
				"wall-clock times compared on the engines' nodes; synchronize the clocks (NTP)", "skew", skew.Round(time.Second))
		})
	}
}
