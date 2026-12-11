package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"

	"quackmux/internal/metrics"
)

// LeaderLabel marks the gateway pod that serves Quack traffic. With leader
// election every healthy replica is ready, and the Service of the HA overlay
// also selects this label, so that it routes to the leader alone.
const LeaderLabel = "quackmux.io/leader"

// leaderLabelValue is the value of LeaderLabel on the leader's pod.
const leaderLabelValue = "true"

// DeletionCostAnnotation is the pod deletion cost of the ReplicaSet
// controller. The leader sets it on its pod, so that scaling down (the old
// ReplicaSet in a rollout, kubectl scale) removes followers first and a
// rollout hands over only once. Followers carry none (cost 0); a value from
// the pod template is overwritten.
const DeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost"

// leaderDeletionCost is the deletion cost of the leader's pod.
const leaderDeletionCost = "100"

// PodNamespaceEnv names the namespace of the gateway's own pod (set it from
// the downward API: fieldRef metadata.namespace).
const PodNamespaceEnv = "POD_NAMESPACE"

// fieldManager names the gateway in the managed fields of the pods it patches.
const fieldManager = "quackmux"

// Default timings of a Labeler (fields of the instance, so that tests can
// shorten them).
const (
	// labelPoll is how often Run evaluates Want without a Kick.
	labelPoll = time.Second
	// labelResync is how often Run writes the desired state although nothing
	// changed: it repairs a label that somebody else changed.
	labelResync = 30 * time.Second
	// labelRequestTimeout bounds one patch.
	labelRequestTimeout = 5 * time.Second
	// labelMinBackoff and labelMaxBackoff bound the retries after a failure.
	labelMinBackoff = 250 * time.Millisecond
	labelMaxBackoff = 5 * time.Second
	// labelPresentPoll is how often RemoveStale checks whether the label on
	// the own pod is confirmed present.
	labelPresentPoll = 100 * time.Millisecond
	// labelReadyPoll is how often RemoveStale then reads the own pod until it
	// is Ready. Each check is a request to the API server, on the client that
	// also renews the lease; the kubelet probes readiness every few seconds
	// anyway.
	labelReadyPoll = 500 * time.Millisecond
)

// OwnPod returns the namespace and the name of the pod the gateway runs in,
// from $POD_NAMESPACE and $POD_NAME. Leader election needs both: the leader
// labels its own pod, and the pod name is its identity in the lease.
func OwnPod() (namespace, name string, err error) {
	namespace = strings.TrimSpace(os.Getenv(PodNamespaceEnv))
	name = strings.TrimSpace(os.Getenv(PodNameEnv))
	var missing []string
	if name == "" {
		missing = append(missing, PodNameEnv)
	}
	if namespace == "" {
		missing = append(missing, PodNamespaceEnv)
	}
	if len(missing) > 0 {
		verb := "is"
		if len(missing) > 1 {
			verb = "are"
		}
		return "", "", fmt.Errorf("ha: leader election needs the gateway to run as a Kubernetes pod that knows its name and namespace, "+
			"but %s %s not set: set %s and %s from the downward API (fieldRef metadata.name and metadata.namespace, "+
			"see deploy/kubernetes/base/deployment.yaml)", strings.Join(missing, " and "), verb, PodNameEnv, PodNamespaceEnv)
	}
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return "", "", fmt.Errorf("ha: invalid %s %q: %s", PodNamespaceEnv, namespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return "", "", fmt.Errorf("ha: invalid %s %q: %s", PodNameEnv, name, strings.Join(errs, "; "))
	}
	return namespace, name, nil
}

// labelState is what this process knows about the label on its own pod.
type labelState int

const (
	// labelUnknown: the label may be on the pod (at start-up, while it is
	// being set, after a failed attempt to set it).
	labelUnknown labelState = iota
	// labelAbsent: a removal succeeded, and the label was not set since.
	labelAbsent
	// labelPresent: setting the label succeeded.
	labelPresent
)

// LabelerOptions configure a Labeler.
type LabelerOptions struct {
	// Client patches pods; it needs "patch" on pods in Namespace.
	Client kubernetes.Interface
	// Namespace and Pod name the gateway's own pod (OwnPod). Required.
	Namespace string
	Pod       string
	// Want reports whether this process serves Quack traffic, that is,
	// whether its pod should carry the label. It is evaluated on Kick, every
	// second and right before the label is set, so it must be cheap and must
	// include the freshness of the lease (a leader that resumed after a
	// freeze must not label its pod). Required.
	Want func() bool
	// Hold, if set, keeps the label as it is while it reports true and Want
	// does not: Run neither sets nor removes it. A leader that shuts down
	// holds its label until its successor serves (make-before-break): its
	// terminating pod stays the endpoint that the Service falls back to
	// while no ready pod carries the label. Hold never sets a label that is
	// absent, and Close removes it regardless.
	Hold func() bool
	// Log receives label changes and API errors; nil discards them.
	Log *slog.Logger
	// Metrics, if set, gets LeaderLabel and LeaderLabelUpdates registered
	// and updated.
	Metrics *metrics.Metrics
}

// Labeler keeps LeaderLabel (and DeletionCostAnnotation) on the gateway's own
// pod in line with Want: set while this process serves Quack traffic, removed
// otherwise. It starts by removing a label that an earlier container of the
// same pod may have left behind. RemoveStale removes the label from the pod
// of a leader whose expired lease this replica took over, once this replica
// serves.
//
// The label steers the Service, but readiness is what keeps a replica that
// does not serve from receiving traffic: such a replica reports ready only
// once the label is confirmed absent (Absent, StandbyReady), and the Service
// routes only to ready pods. Methods are safe for concurrent use.
type Labeler struct {
	client kubernetes.Interface
	ns     string
	pod    string
	want   func() bool
	hold   func() bool
	log    *slog.Logger
	met    *metrics.Metrics

	poll, resync, requestTimeout time.Duration
	minBackoff, maxBackoff       time.Duration
	presentPoll, readyPoll       time.Duration

	kick chan struct{}

	// op serialises the patches of the own pod (a semaphore that a context
	// can give up on), so that the removal in Close cannot be overtaken by a
	// set that is already under way.
	op chan struct{}

	mu      sync.Mutex
	closed  bool
	state   labelState
	written time.Time // last successful patch of the own pod
	err     error     // last error for the own pod; nil after a success
}

// NewLabeler validates the options and creates a Labeler. It does not contact
// the Kubernetes API.
func NewLabeler(o LabelerOptions) (*Labeler, error) {
	if o.Client == nil {
		return nil, errors.New("ha: the leader label needs a Kubernetes client")
	}
	if o.Want == nil {
		return nil, errors.New("ha: the leader label needs a Want function")
	}
	ns, pod := strings.TrimSpace(o.Namespace), strings.TrimSpace(o.Pod)
	if ns == "" || pod == "" {
		return nil, errors.New("ha: the leader label needs the namespace and the name of the gateway's pod")
	}
	log := o.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	l := &Labeler{
		client: o.Client, ns: ns, pod: pod, want: o.Want, hold: o.Hold, met: o.Metrics,
		log:  log.With("component", "ha", "pod", ns+"/"+pod, "label", LeaderLabel),
		poll: labelPoll, resync: labelResync, requestTimeout: labelRequestTimeout,
		minBackoff: labelMinBackoff, maxBackoff: labelMaxBackoff,
		presentPoll: labelPresentPoll, readyPoll: labelReadyPoll,
		kick: make(chan struct{}, 1), op: make(chan struct{}, 1),
	}
	if l.met != nil {
		l.met.RegisterLeaderLabel()
	}
	l.setGauge(false)
	return l, nil
}

// Pod returns "namespace/name" of the gateway's own pod.
func (l *Labeler) Pod() string { return l.ns + "/" + l.pod }

// Init removes the label from the own pod, which Run would do first: a
// container that restarts in the same pod finds the label of its
// predecessor. It fails when retrying cannot help, so that a gateway that
// can never label its pod does not start: the pod does not exist (POD_NAME
// or POD_NAMESPACE do not name it) or the API server refuses the patch (the
// Role lacks "patch" on pods, an admission webhook objects). Other errors,
// such as an API server that is not reachable yet, are only logged: Run
// retries, and the pod stays unready until the removal succeeded.
func (l *Labeler) Init(ctx context.Context) error {
	err := l.apply(ctx, false)
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err):
		return fmt.Errorf("ha: the gateway pod %s does not exist: %s and %s must name the pod the gateway runs in "+
			"(downward API, see deploy/kubernetes/base/deployment.yaml)", l.Pod(), PodNameEnv, PodNamespaceEnv)
	case apierrors.IsForbidden(err):
		return fmt.Errorf("ha: the gateway may not label its pod %s, which leader election needs (its Role must allow "+
			"\"patch\" on pods in namespace %s, see deploy/kubernetes/base/rbac.yaml): %w", l.Pod(), l.ns, err)
	}
	return nil
}

// Kick makes Run evaluate Want at once (call it when serving starts or ends).
func (l *Labeler) Kick() {
	select {
	case l.kick <- struct{}{}:
	default:
	}
}

// Absent reports whether the label is known to be absent from the own pod: a
// removal succeeded, and the label was not set since. A replica that does not
// serve reports ready only then.
func (l *Labeler) Absent() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state == labelAbsent
}

// Present reports whether the label is known to be on the own pod: setting
// it succeeded, and it was not removed since. It is set only while Want
// reports true, so a leader whose label is present serves.
func (l *Labeler) Present() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state == labelPresent
}

// Status describes the label on the own pod for readiness messages.
func (l *Labeler) Status() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var s string
	switch l.state {
	case labelAbsent:
		s = "absent"
	case labelPresent:
		s = "present"
	default:
		s = "not yet removed"
	}
	if l.err != nil {
		s += ": " + l.err.Error()
	}
	return s
}

// ReasonSteppingDown is why a replica that led in its current term, and
// whose lease is no longer fresh, neither serves nor reports ready: its term
// ended, or it resumed after a freeze and its watchdog is about to end it.
// It restarts as a follower.
const ReasonSteppingDown = "stepping down: the lease is no longer fresh"

// StandbyReady is the readiness of a replica with leader election that does
// not serve. Only a follower that could take over at once is ready: it
// campaigns for the lease (after the campaign delay of a fresh process), a
// request for the lease succeeded recently (it may use the lease, and the
// API server answers it), and the label is confirmed absent from its pod,
// so that the Service cannot route to it. A leader is no standby: nobody
// else may take the lease over while it renews it. So a leader that does not
// serve yet (its engine registry has not synced) is not ready, and neither is
// one that steps down (Elector.SteppingDown), which is about to restart. A
// replica that serves is ready without asking.
func StandbyReady(e *Elector, l *Labeler) (bool, string) {
	switch {
	case e.SteppingDown():
		return false, ReasonSteppingDown
	case e.IsLeader():
		return false, "leading, but not serving yet"
	case !l.Absent():
		return false, "label " + LeaderLabel + " of pod " + l.Pod() + " " + l.Status()
	case !e.Campaigning():
		return false, "waiting to campaign for leadership"
	}
	if ok, why := e.leaseUsable(); !ok {
		return false, why
	}
	return true, ""
}

// Run keeps the label in line with Want until ctx ends. It writes the desired
// state at once unless Init just did (at start-up that removes a stale
// label), on every change and every resync period; failures are retried with
// backoff.
func (l *Labeler) Run(ctx context.Context) {
	var backoff time.Duration
	for {
		want := l.desired()
		l.mu.Lock()
		state, written := l.state, l.written
		l.mu.Unlock()
		wait := l.poll
		mismatch := (want && state != labelPresent) || (!want && state != labelAbsent)
		if !want && l.holding() {
			// Keep the label as it is (see LabelerOptions.Hold).
			mismatch, written = false, time.Now()
		}
		if mismatch || time.Since(written) >= l.resync {
			if err := l.apply(ctx, want); err != nil {
				if ctx.Err() != nil {
					return
				}
				backoff = max(l.minBackoff, min(2*backoff, l.maxBackoff))
				wait = backoff
			} else {
				backoff = 0
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-l.kick:
			t.Stop()
		case <-t.C:
		}
	}
}

// Close stops setting the label and removes it from the own pod. It returns
// once the removal succeeded, or with the last error when ctx ends. A set
// that is under way lands first; if ctx ends before that, Run removes the
// label afterwards. The gateway calls Close when it shuts down, before it
// releases the lease.
func (l *Labeler) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	backoff := l.minBackoff
	for {
		err := l.apply(ctx, false)
		if err == nil {
			return nil
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
		backoff = min(2*backoff, l.maxBackoff)
	}
}

// RemoveStale removes the label from another pod: the pod of the leader whose
// expired lease this replica took over (Elector.Displaced). That pod may sit
// on a lost node and count as ready until the node controller notices, or it
// may be a leader that shuts down and holds its label until a successor
// serves (LabelerOptions.Hold), whose lease release did not land.
//
// It first waits until this replica serves and the Service can route to it:
// until the label on the own pod is confirmed present (Present) and the
// Ready condition of the own pod is true, the same that a leader that hands
// over requires of its successor (PeerFinder). A new leader reports not
// ready while its engine registry syncs, and the kubelet notices that it
// serves only at its next probe. Until then the pod of the previous leader
// keeps its label, so that the Service still has the endpoint it falls back
// to (a terminating pod that still reports ready) instead of none. Then it
// retries until the label is gone (or the pod is). It gives up when ctx
// ends, the Labeler is closed or fresh reports false (this replica no longer
// leads), while it waits as well as while it retries.
func (l *Labeler) RemoveStale(ctx context.Context, pod string, fresh func() bool) error {
	pod = strings.TrimSpace(pod)
	if pod == "" || pod == l.pod {
		return nil
	}
	stop := func() error {
		l.mu.Lock()
		closed := l.closed
		l.mu.Unlock()
		if closed || (fresh != nil && !fresh()) {
			return errors.New("ha: not removing the leader label of " + pod + ": no longer leading")
		}
		return nil
	}
	var lastErr string // the last error reading the own pod, logged once
	for {
		if err := stop(); err != nil {
			return err
		}
		why, poll := "this pod was not labelled", l.presentPoll
		if l.Present() {
			ready, err := l.ownPodReady(ctx)
			if ready {
				break
			}
			why, poll = "this pod is not ready", l.readyPoll
			if err != nil {
				why = "reading this pod failed: " + err.Error()
				if err.Error() != lastErr {
					l.log.Warn("reading this pod failed; the leader label of the previous leader stays until it is ready",
						"previousLeader", pod, "err", err)
				}
				lastErr = err.Error()
			}
		}
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("ha: not removing the leader label of %s: %s: %w", pod, why, context.Cause(ctx))
		case <-t.C:
		}
	}
	backoff := l.minBackoff
	for {
		if err := stop(); err != nil {
			return err
		}
		err := l.patch(ctx, pod, false)
		if apierrors.IsNotFound(err) {
			err = nil // the pod is gone, and its label with it
		}
		l.count("remove_stale", err)
		if err == nil {
			l.log.Info("removed the leader label from the pod of the previous leader", "previousLeader", pod)
			return nil
		}
		l.log.Warn("removing the leader label from the pod of the previous leader failed; retrying", "previousLeader", pod, "err", err)
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
		backoff = min(2*backoff, l.maxBackoff)
	}
}

// ownPodReady reads the own pod and reports whether its Ready condition is
// true.
func (l *Labeler) ownPodReady(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, l.requestTimeout)
	defer cancel()
	p, err := l.client.CoreV1().Pods(l.ns).Get(ctx, l.pod, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	return podReady(p), nil
}

// holding reports whether the label is held as it is (LabelerOptions.Hold);
// never after Close.
func (l *Labeler) holding() bool {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	return !closed && l.hold != nil && l.hold()
}

// desired reports whether the own pod should carry the label now.
func (l *Labeler) desired() bool {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	return !closed && l.want()
}

// apply sets the label on the own pod or removes it.
func (l *Labeler) apply(ctx context.Context, set bool) error {
	select {
	case l.op <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("ha: gave up waiting for the patch of pod %s that is under way: %w", l.Pod(), context.Cause(ctx))
	}
	defer func() { <-l.op }()
	l.mu.Lock()
	before := l.state
	l.mu.Unlock()
	if set {
		// Fence, as late as possible: a leader that resumed after a freeze
		// (or that is shutting down) must not label its pod.
		if !l.desired() {
			return nil
		}
		l.mu.Lock()
		l.state = labelUnknown // from now on the label may be on the pod
		l.mu.Unlock()
	}
	err := l.patch(ctx, l.pod, set)
	action := "remove"
	if set {
		action = "set"
	}
	l.count(action, err)

	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		if l.err == nil || l.err.Error() != err.Error() {
			l.log.Warn("updating the leader label of this pod failed; retrying", "set", set, "err", err)
		}
		l.err = err
		return err // a failed removal leaves the state as it was
	}
	if l.err != nil {
		l.log.Info("updating the leader label of this pod works again")
	}
	l.err = nil
	l.written = time.Now()
	if set {
		l.state = labelPresent
	} else {
		l.state = labelAbsent
	}
	if before != l.state { // not for a resync
		if set {
			l.log.Info("labelled this pod as the leader")
		} else {
			l.log.Info("the leader label is absent from this pod")
		}
	}
	l.setGauge(set)
	return nil
}

// patch sets or removes the label and the deletion cost of a pod with a JSON
// merge patch. Removing an absent label changes nothing (the API server does
// not write the pod); a missing pod is an error.
func (l *Labeler) patch(ctx context.Context, pod string, set bool) error {
	var label, cost any // nil removes the key
	if set {
		label, cost = leaderLabelValue, leaderDeletionCost
	}
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"labels":      map[string]any{LeaderLabel: label},
		"annotations": map[string]any{DeletionCostAnnotation: cost},
	}})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, l.requestTimeout)
	defer cancel()
	_, err = l.client.CoreV1().Pods(l.ns).Patch(ctx, pod, types.MergePatchType, body, metav1.PatchOptions{FieldManager: fieldManager})
	return err
}

func (l *Labeler) count(action string, err error) {
	if l.met == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	l.met.LeaderLabelUpdates.WithLabelValues(action, result).Inc()
}

func (l *Labeler) setGauge(present bool) {
	if l.met == nil {
		return
	}
	if present {
		l.met.LeaderLabel.Set(1)
	} else {
		l.met.LeaderLabel.Set(0)
	}
}
