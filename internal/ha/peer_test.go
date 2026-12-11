package ha

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	// peerLeaseNamespace differs from the namespace of the gateway pods
	// (testNamespace), as with ha.namespace or engines in another namespace.
	peerLeaseNamespace = "quackmux-leases"
	peerPort           = 9494
	thirdPod           = "quackmux-abc-3"
)

// peerCluster is a fake cluster with the lease in peerLeaseNamespace and the
// gateway pods in testNamespace. It counts the reads of the finder without
// client.Actions, which blocks while a reactor blocks, and fails them with
// leaseErr or podErr while those are set.
type peerCluster struct {
	client    *fake.Clientset
	leaseGets atomic.Int32
	podGets   atomic.Int32
	leaseErr  atomic.Pointer[error]
	podErr    atomic.Pointer[error]
}

func newPeerCluster() *peerCluster {
	c := &peerCluster{client: fake.NewSimpleClientset()}
	c.client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		c.leaseGets.Add(1)
		if err := c.leaseErr.Load(); err != nil {
			return true, nil, *err
		}
		return false, nil, nil
	})
	c.client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		c.podGets.Add(1)
		if err := c.podErr.Load(); err != nil {
			return true, nil, *err
		}
		return false, nil, nil
	})
	return c
}

// failLeases makes reads of the lease fail with err (nil: they work).
func (c *peerCluster) failLeases(err error) {
	if err == nil {
		c.leaseErr.Store(nil)
		return
	}
	c.leaseErr.Store(&err)
}

// setLease creates or updates the lease; a nil holder leaves
// holderIdentity unset.
func (c *peerCluster) setLease(t *testing.T, holder *string) {
	t.Helper()
	ctx := context.Background()
	leases := c.client.CoordinationV1().Leases(peerLeaseNamespace)
	l := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: testLease, Namespace: peerLeaseNamespace},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: holder, LeaseDurationSeconds: pointer(int32(15)),
			RenewTime: &metav1.MicroTime{Time: time.Now()}},
	}
	if _, err := leases.Update(ctx, l, metav1.UpdateOptions{}); apierrors.IsNotFound(err) {
		_, err = leases.Create(ctx, l, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create lease: %v", err)
		}
	} else if err != nil {
		t.Fatalf("update lease: %v", err)
	}
}

func (c *peerCluster) setHolder(t *testing.T, holder string) {
	t.Helper()
	c.setLease(t, &holder)
}

// putPod creates or replaces a pod.
func (c *peerCluster) putPod(t *testing.T, p *corev1.Pod) {
	t.Helper()
	ctx := context.Background()
	pods := c.client.CoreV1().Pods(p.Namespace)
	if _, err := pods.Update(ctx, p, metav1.UpdateOptions{}); apierrors.IsNotFound(err) {
		if _, err = pods.Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	} else if err != nil {
		t.Fatalf("update pod: %v", err)
	}
}

// servingPod returns a gateway pod that serves: it carries the leader
// label, is Ready and has the pod IP ip.
func servingPod(name, ip string) *corev1.Pod {
	p := gatewayPod(name, true)
	p.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		PodIP:      ip,
		PodIPs:     []corev1.PodIP{{IP: ip}},
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	return p
}

// newPeerFinder returns a finder for testPod with a short poll interval;
// mod may change the options first.
func newPeerFinder(t *testing.T, c *peerCluster, mod func(*PeerOptions)) *PeerFinder {
	t.Helper()
	o := PeerOptions{
		Client: c.client, LeaseNamespace: peerLeaseNamespace, LeaseName: testLease,
		PodNamespace: testNamespace, Identity: testPod, Port: peerPort,
		PollInterval: 5 * time.Millisecond, Log: testLogger(t),
	}
	if mod != nil {
		mod(&o)
	}
	f, err := NewPeerFinder(o)
	if err != nil {
		t.Fatalf("NewPeerFinder: %v", err)
	}
	return f
}

func pointer[T any](v T) *T { return &v }

// fakeClock is a settable clock for the cache of a PeerFinder.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func useFakeClock(f *PeerFinder) *fakeClock {
	c := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	f.now = c.Now
	return c
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// wantLeader checks the result of Leader or Current.
func wantLeader(t *testing.T, what string, p Peer, ok bool, err error, want Peer) {
	t.Helper()
	if err != nil || !ok || p != want {
		t.Fatalf("%s = %+v, %v, %v; want %+v, true, nil", what, p, ok, err, want)
	}
}

// wantNoLeader checks that Leader or Current found no serving peer and no
// error.
func wantNoLeader(t *testing.T, what string, p Peer, ok bool, err error) {
	t.Helper()
	if err != nil || ok || p != (Peer{}) {
		t.Fatalf("%s = %+v, %v, %v; want no peer and no error", what, p, ok, err)
	}
}

// waitResult is the outcome of WaitForLeader in the background.
type waitResult struct {
	p   Peer
	err error
}

func waitInBackground(ctx context.Context, f *PeerFinder) <-chan waitResult {
	ch := make(chan waitResult, 1)
	go func() {
		p, err := f.WaitForLeader(ctx)
		ch <- waitResult{p, err}
	}()
	return ch
}

func receive(t *testing.T, ch <-chan waitResult) waitResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(waitTimeout):
		t.Fatalf("WaitForLeader did not return within %s", waitTimeout)
	}
	return waitResult{}
}

// ---- configuration --------------------------------------------------------

func TestNewPeerFinder(t *testing.T) {
	client := fake.NewSimpleClientset()
	valid := func() PeerOptions {
		return PeerOptions{Client: client, LeaseNamespace: peerLeaseNamespace, PodNamespace: testNamespace,
			Identity: testPod, Port: peerPort}
	}
	invalid := []struct {
		name string
		mod  func(*PeerOptions)
		want string
	}{
		{"no client", func(o *PeerOptions) { o.Client = nil }, "Kubernetes client"},
		{"no lease namespace", func(o *PeerOptions) { o.LeaseNamespace = " " }, "namespace of the lease"},
		{"invalid lease namespace", func(o *PeerOptions) { o.LeaseNamespace = "Prod" }, "invalid lease namespace"},
		{"invalid lease name", func(o *PeerOptions) { o.LeaseName = "Quackmux Prod" }, "invalid lease name"},
		{"no pod namespace", func(o *PeerOptions) { o.PodNamespace = "" }, "namespace of the gateway pods"},
		{"invalid pod namespace", func(o *PeerOptions) { o.PodNamespace = "a/b" }, "invalid pod namespace"},
		{"no port", func(o *PeerOptions) { o.Port = 0 }, "invalid port 0"},
		{"port out of range", func(o *PeerOptions) { o.Port = 65536 }, "invalid port 65536"},
		{"negative poll interval", func(o *PeerOptions) { o.PollInterval = -time.Second }, "negative poll interval"},
		{"negative cache TTL", func(o *PeerOptions) { o.CacheTTL = -time.Second }, "negative cache TTL"},
		{"negative request timeout", func(o *PeerOptions) { o.RequestTimeout = -time.Second }, "negative request timeout"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			o := valid()
			tc.mod(&o)
			if f, err := NewPeerFinder(o); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewPeerFinder = %v, %v; want an error with %q", f, err, tc.want)
			}
		})
	}

	t.Run("defaults", func(t *testing.T) {
		t.Setenv(PodNameEnv, otherPod)
		o := valid()
		o.Identity = ""
		f, err := NewPeerFinder(o)
		if err != nil {
			t.Fatal(err)
		}
		if f.poll != DefaultPeerPollInterval || f.ttl != DefaultPeerCacheTTL || f.requestTimeout != DefaultPeerRequestTimeout {
			t.Fatalf("timings = %s, %s, %s", f.poll, f.ttl, f.requestTimeout)
		}
		if f.Lease() != peerLeaseNamespace+"/"+DefaultLeaseName || f.identity != otherPod || f.port != "9494" ||
			f.podNamespace != testNamespace {
			t.Fatalf("lease %s identity %s port %s pod namespace %s", f.Lease(), f.identity, f.port, f.podNamespace)
		}
	})
	t.Run("explicit values", func(t *testing.T) {
		o := valid()
		o.LeaseName, o.PollInterval, o.CacheTTL, o.RequestTimeout = testLease, time.Second, 3*time.Second, time.Minute
		f, err := NewPeerFinder(o)
		if err != nil {
			t.Fatal(err)
		}
		if f.poll != time.Second || f.ttl != 3*time.Second || f.requestTimeout != time.Minute ||
			f.Lease() != peerLeaseNamespace+"/"+testLease || f.identity != testPod {
			t.Fatalf("finder = %+v", f)
		}
	})
}

func TestElectorPeerOptions(t *testing.T) {
	client := fake.NewSimpleClientset()
	cfg := shortTimings()
	cfg.Namespace = peerLeaseNamespace
	e := newElector(t, client, testPod, cfg, nil)
	o := e.PeerOptions()
	if o.Client != client || o.LeaseNamespace != peerLeaseNamespace || o.LeaseName != testLease || o.Identity != testPod {
		t.Fatalf("PeerOptions = %+v", o)
	}
	o.PodNamespace, o.Port = testNamespace, peerPort
	f, err := NewPeerFinder(o)
	if err != nil {
		t.Fatal(err)
	}
	if f.Lease() != e.Lease() {
		t.Fatalf("finder reads lease %s, the elector uses %s", f.Lease(), e.Lease())
	}
}

func TestListenPort(t *testing.T) {
	for listen, want := range map[string]int{
		":9494":         9494,
		"0.0.0.0:9494":  9494,
		"[::]:9494":     9494,
		"127.0.0.1:1":   1,
		" :65535 ":      65535,
		"[fd00::1]:443": 443,
	} {
		if got, err := ListenPort(listen); err != nil || got != want {
			t.Errorf("ListenPort(%q) = %d, %v; want %d", listen, got, err, want)
		}
	}
	for _, listen := range []string{"", "9494", ":0", ":65536", ":-1", ":no-such-service-quackmux", "[::1]"} {
		if got, err := ListenPort(listen); err == nil {
			t.Errorf("ListenPort(%q) = %d, nil; want an error", listen, got)
		}
	}
}

// ---- one check ------------------------------------------------------------

func TestPeerFinderHolderChanges(t *testing.T) {
	c := newPeerCluster()
	c.putPod(t, servingPod(testPod, "10.0.0.1"))
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	f := newPeerFinder(t, c, nil)
	ctx := context.Background()

	// This replica leads: its own pod serves, but it is no peer.
	c.setHolder(t, testPod)
	p, ok, err := f.Leader(ctx)
	wantNoLeader(t, "Leader while this replica holds the lease", p, ok, err)
	if c.podGets.Load() != 0 {
		t.Fatalf("read %d pods while this replica holds the lease", c.podGets.Load())
	}
	if r := f.lookup(ctx); !strings.Contains(r.reason, "this replica holds") {
		t.Fatalf("reason = %q", r.reason)
	}

	// Another replica took over.
	c.setHolder(t, otherPod)
	p, ok, err = f.Leader(ctx)
	wantLeader(t, "Leader after the takeover", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.2:9494"})
	if host, port, err := net.SplitHostPort(p.Addr); err != nil || host != "10.0.0.2" || port != "9494" {
		t.Fatalf("Addr %q splits into %q, %q, %v", p.Addr, host, port, err)
	}

	// The holder changes to a replica whose pod is gone.
	c.setHolder(t, thirdPod)
	p, ok, err = f.Leader(ctx)
	wantNoLeader(t, "Leader with a holder without pod", p, ok, err)
	if r := f.lookup(ctx); !strings.Contains(r.reason, "does not exist") {
		t.Fatalf("reason = %q", r.reason)
	}

	// And back to this replica.
	c.setHolder(t, testPod)
	p, ok, err = f.Leader(ctx)
	wantNoLeader(t, "Leader after this replica took the lease back", p, ok, err)
}

func TestPeerFinderServingPod(t *testing.T) {
	cases := []struct {
		name   string
		mod    func(*corev1.Pod)
		want   string // Addr; "" if the pod does not serve
		reason string
	}{
		{"serving", func(*corev1.Pod) {}, "10.0.0.2:9494", ""},
		{"no leader label", func(p *corev1.Pod) { delete(p.Labels, LeaderLabel) }, "", "does not carry " + LeaderLabel},
		{"leader label false", func(p *corev1.Pod) { p.Labels[LeaderLabel] = "false" }, "", "does not carry"},
		{"not ready", func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse }, "", "is not ready"},
		{"readiness unknown", func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionUnknown }, "", "is not ready"},
		{"no Ready condition", func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}}
		}, "", "is not ready"},
		{"being deleted", func(p *corev1.Pod) {
			p.DeletionTimestamp = &metav1.Time{Time: time.Now()}
			p.DeletionGracePeriodSeconds = pointer(int64(600))
		}, "", "is being deleted"},
		{"no pod IP", func(p *corev1.Pod) { p.Status.PodIP, p.Status.PodIPs = "", nil }, "", "has no pod IP"},
		{"invalid pod IP", func(p *corev1.Pod) { p.Status.PodIP = "10.0.0" }, "", "invalid pod IP"},
		{"pod IP only in podIPs", func(p *corev1.Pod) { p.Status.PodIP = "" }, "10.0.0.2:9494", ""},
		{"IPv6 pod IP", func(p *corev1.Pod) {
			p.Status.PodIP, p.Status.PodIPs = "fd00:10:244::7", []corev1.PodIP{{IP: "fd00:10:244::7"}, {IP: "10.0.0.2"}}
		}, "[fd00:10:244::7]:9494", ""},
		{"IPv6 pod IP in long form", func(p *corev1.Pod) { p.Status.PodIP = "fd00:0010:0244:0000:0000:0000:0000:0007" },
			"[fd00:10:244::7]:9494", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newPeerCluster()
			pod := servingPod(otherPod, "10.0.0.2")
			tc.mod(pod)
			c.putPod(t, pod)
			c.setHolder(t, otherPod)
			f := newPeerFinder(t, c, nil)

			p, ok, err := f.Leader(context.Background())
			if tc.want == "" {
				wantNoLeader(t, "Leader", p, ok, err)
				r := f.lookup(context.Background())
				if !strings.Contains(r.reason, tc.reason) || !strings.Contains(r.reason, testNamespace+"/"+otherPod) {
					t.Fatalf("reason = %q; want it to name the pod and contain %q", r.reason, tc.reason)
				}
				return
			}
			wantLeader(t, "Leader", p, ok, err, Peer{Name: otherPod, Addr: tc.want})
			if _, _, err := net.SplitHostPort(p.Addr); err != nil {
				t.Fatalf("Addr %q: %v", p.Addr, err)
			}
		})
	}
}

func TestPeerFinderWithoutHolder(t *testing.T) {
	cases := []struct {
		name   string
		setup  func(*testing.T, *peerCluster)
		reason string
	}{
		{"lease missing", func(*testing.T, *peerCluster) {}, "does not exist"},
		{"holder unset", func(t *testing.T, c *peerCluster) { c.setLease(t, nil) }, "has no holder"},
		{"holder empty (released)", func(t *testing.T, c *peerCluster) { c.setHolder(t, "") }, "has no holder"},
		{"holder blank", func(t *testing.T, c *peerCluster) { c.setHolder(t, "  ") }, "has no holder"},
		{"holder is no pod name", func(t *testing.T, c *peerCluster) { c.setHolder(t, "gw/../x") }, "is no pod name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newPeerCluster()
			c.putPod(t, servingPod(otherPod, "10.0.0.2")) // serves, but the lease does not name it
			tc.setup(t, c)
			f := newPeerFinder(t, c, nil)
			p, ok, err := f.Leader(context.Background())
			wantNoLeader(t, "Leader", p, ok, err)
			if r := f.lookup(context.Background()); !strings.Contains(r.reason, tc.reason) {
				t.Fatalf("reason = %q; want %q", r.reason, tc.reason)
			}
			if n := c.podGets.Load(); n != 0 {
				t.Fatalf("read %d pods without a lease holder", n)
			}
		})
	}
}

func TestPeerFinderAPIErrors(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, testLease,
		errors.New("no Role in this namespace"))
	t.Run("lease", func(t *testing.T) {
		c := newPeerCluster()
		c.failLeases(forbidden)
		f := newPeerFinder(t, c, nil)
		p, ok, err := f.Leader(context.Background())
		if err == nil || ok || p != (Peer{}) {
			t.Fatalf("Leader = %+v, %v, %v; want an error", p, ok, err)
		}
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), peerLeaseNamespace+"/"+testLease) {
			t.Fatalf("error %v: want a Forbidden error that names the lease", err)
		}
	})
	t.Run("pod", func(t *testing.T) {
		c := newPeerCluster()
		c.setHolder(t, otherPod)
		err := errUnavailable
		c.podErr.Store(&err)
		f := newPeerFinder(t, c, nil)
		p, ok, err := f.Leader(context.Background())
		if !errors.Is(err, errUnavailable) || ok || p != (Peer{}) {
			t.Fatalf("Leader = %+v, %v, %v; want %v", p, ok, err, errUnavailable)
		}
		if !strings.Contains(err.Error(), testNamespace+"/"+otherPod) {
			t.Fatalf("error %v does not name the pod", err)
		}
	})
	t.Run("cancelled context", func(t *testing.T) {
		c := newPeerCluster()
		c.setHolder(t, otherPod)
		c.putPod(t, servingPod(otherPod, "10.0.0.2"))
		f := newPeerFinder(t, c, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p, ok, err := f.Leader(ctx)
		if !errors.Is(err, context.Canceled) || ok || p != (Peer{}) {
			t.Fatalf("Leader = %+v, %v, %v; want context.Canceled", p, ok, err)
		}
		if n := c.leaseGets.Load(); n != 0 {
			t.Fatalf("read the lease %d times with a cancelled context", n)
		}
		// The cut-short lookup is not cached.
		p, ok, err = f.Current(context.Background())
		wantLeader(t, "Current", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.2:9494"})
	})
}

// ---- waiting --------------------------------------------------------------

func TestWaitForLeaderReturnsOnceServing(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	pod := servingPod(otherPod, "10.0.0.2")
	delete(pod.Labels, LeaderLabel) // holds the lease, but has not synced yet
	pod.Status.Conditions[0].Status = corev1.ConditionFalse
	c.putPod(t, pod)
	f := newPeerFinder(t, c, nil)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	ch := waitInBackground(ctx, f)
	waitFor(t, "several polls", func() bool { return c.leaseGets.Load() >= 3 })

	// Ready, but not labelled yet: still waiting.
	pod.Status.Conditions[0].Status = corev1.ConditionTrue
	c.putPod(t, pod)
	gets := c.podGets.Load()
	waitFor(t, "a poll of the ready pod", func() bool { return c.podGets.Load() >= gets+2 })
	select {
	case r := <-ch:
		t.Fatalf("WaitForLeader returned %+v, %v before the pod served", r.p, r.err)
	default:
	}

	pod.Labels[LeaderLabel] = leaderLabelValue
	c.putPod(t, pod)
	r := receive(t, ch)
	if r.err != nil || r.p != (Peer{Name: otherPod, Addr: "10.0.0.2:9494"}) {
		t.Fatalf("WaitForLeader = %+v, %v", r.p, r.err)
	}
}

func TestWaitForLeaderAfterHolderChange(t *testing.T) {
	c := newPeerCluster()
	c.putPod(t, servingPod(testPod, "10.0.0.1"))
	c.putPod(t, servingPod(otherPod, "fd00::2"))
	c.setHolder(t, testPod)
	f := newPeerFinder(t, c, nil)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	ch := waitInBackground(ctx, f)
	waitFor(t, "several polls", func() bool { return c.leaseGets.Load() >= 3 })
	c.setHolder(t, "") // released
	waitFor(t, "more polls", func() bool { return c.leaseGets.Load() >= 6 })
	select {
	case r := <-ch:
		t.Fatalf("WaitForLeader returned %+v, %v without a peer", r.p, r.err)
	default:
	}
	c.setHolder(t, otherPod)
	r := receive(t, ch)
	if r.err != nil || r.p != (Peer{Name: otherPod, Addr: "[fd00::2]:9494"}) {
		t.Fatalf("WaitForLeader = %+v, %v", r.p, r.err)
	}
}

func TestWaitForLeaderContext(t *testing.T) {
	t.Run("cancelled before", func(t *testing.T) {
		c := newPeerCluster()
		c.setHolder(t, otherPod)
		c.putPod(t, servingPod(otherPod, "10.0.0.2"))
		f := newPeerFinder(t, c, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p, err := f.WaitForLeader(ctx)
		if !errors.Is(err, context.Canceled) || p != (Peer{}) {
			t.Fatalf("WaitForLeader = %+v, %v; want context.Canceled", p, err)
		}
	})
	t.Run("deadline names the reason", func(t *testing.T) {
		c := newPeerCluster()
		c.setHolder(t, otherPod)
		pod := servingPod(otherPod, "10.0.0.2")
		pod.Status.Conditions[0].Status = corev1.ConditionFalse
		c.putPod(t, pod)
		f := newPeerFinder(t, c, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		p, err := f.WaitForLeader(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || p != (Peer{}) {
			t.Fatalf("WaitForLeader = %+v, %v; want context.DeadlineExceeded", p, err)
		}
		if !strings.Contains(err.Error(), "is not ready") || !strings.Contains(err.Error(), peerLeaseNamespace+"/"+testLease) {
			t.Fatalf("error %q: want the lease and the reason", err)
		}
		if n := c.leaseGets.Load(); n < 2 {
			t.Fatalf("read the lease %d times in 100ms with a 5ms poll interval", n)
		}
	})
	t.Run("cause", func(t *testing.T) {
		c := newPeerCluster()
		f := newPeerFinder(t, c, nil)
		handedOver := errors.New("handover timeout")
		ctx, cancel := context.WithCancelCause(context.Background())
		ch := waitInBackground(ctx, f)
		waitFor(t, "a poll", func() bool { return c.leaseGets.Load() >= 2 })
		cancel(handedOver)
		r := receive(t, ch)
		if !errors.Is(r.err, handedOver) || !strings.Contains(r.err.Error(), "does not exist") {
			t.Fatalf("WaitForLeader = %+v, %v; want the cause and the reason", r.p, r.err)
		}
	})
	t.Run("cancelled during a lookup that hangs", func(t *testing.T) {
		c := newPeerCluster()
		c.setHolder(t, otherPod)
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		c.client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			return false, nil, nil
		})
		f := newPeerFinder(t, c, nil)
		ctx, cancel := context.WithCancel(context.Background())
		ch := waitInBackground(ctx, f)
		<-entered
		cancel()
		r := receive(t, ch)
		close(release)
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("WaitForLeader = %+v, %v; want context.Canceled", r.p, r.err)
		}
	})
}

func TestWaitForLeaderKeepsPollingThroughErrors(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	c.failLeases(errUnavailable)
	f := newPeerFinder(t, c, nil)

	// Gives up with the last error when the API server does not recover.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if p, err := f.WaitForLeader(ctx); !errors.Is(err, context.DeadlineExceeded) ||
		!strings.Contains(err.Error(), errUnavailable.Error()) {
		t.Fatalf("WaitForLeader = %+v, %v; want the deadline and the last error", p, err)
	}

	// Returns once it recovers.
	ctx, cancel = context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	ch := waitInBackground(ctx, f)
	n := c.leaseGets.Load()
	waitFor(t, "polls that fail", func() bool { return c.leaseGets.Load() >= n+3 })
	c.failLeases(nil)
	r := receive(t, ch)
	if r.err != nil || r.p != (Peer{Name: otherPod, Addr: "10.0.0.2:9494"}) {
		t.Fatalf("WaitForLeader = %+v, %v", r.p, r.err)
	}
}

// ---- cache ----------------------------------------------------------------

func TestPeerFinderCurrentCache(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	f := newPeerFinder(t, c, func(o *PeerOptions) { o.PollInterval, o.CacheTTL = 100*time.Millisecond, time.Second })
	clock := useFakeClock(f)
	ctx := context.Background()
	two := Peer{Name: otherPod, Addr: "10.0.0.2:9494"}

	// A serving leader is reused for the TTL.
	for range 10 {
		p, ok, err := f.Current(ctx)
		wantLeader(t, "Current", p, ok, err, two)
		clock.Advance(50 * time.Millisecond)
	}
	if l, p := c.leaseGets.Load(), c.podGets.Load(); l != 1 || p != 1 {
		t.Fatalf("10 calls within the TTL read the lease %d and the pod %d times; want 1 each", l, p)
	}

	// After the TTL Current looks again and sees the change.
	c.putPod(t, servingPod(otherPod, "10.0.0.22"))
	clock.Advance(500 * time.Millisecond)
	p, ok, err := f.Current(ctx)
	wantLeader(t, "Current after the TTL", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.22:9494"})
	if n := c.leaseGets.Load(); n != 2 {
		t.Fatalf("lease reads = %d; want 2", n)
	}

	// Without a serving leader the result is reused for the poll interval
	// only.
	c.setHolder(t, "")
	clock.Advance(time.Second)
	p, ok, err = f.Current(ctx)
	wantNoLeader(t, "Current after the release", p, ok, err)
	clock.Advance(99 * time.Millisecond)
	p, ok, err = f.Current(ctx)
	wantNoLeader(t, "Current within the poll interval", p, ok, err)
	if n := c.leaseGets.Load(); n != 3 {
		t.Fatalf("lease reads = %d; want 3", n)
	}
	c.setHolder(t, otherPod)
	clock.Advance(time.Millisecond)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after the poll interval", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.22:9494"})
	if n := c.leaseGets.Load(); n != 4 {
		t.Fatalf("lease reads = %d; want 4", n)
	}

	// A failed lookup is also reused for the poll interval only.
	c.failLeases(errUnavailable)
	clock.Advance(time.Second)
	if _, ok, err = f.Current(ctx); !errors.Is(err, errUnavailable) || ok {
		t.Fatalf("Current = %v, %v; want %v", ok, err, errUnavailable)
	}
	c.failLeases(nil)
	clock.Advance(50 * time.Millisecond)
	if _, _, err = f.Current(ctx); !errors.Is(err, errUnavailable) {
		t.Fatalf("Current within the poll interval = %v; want the cached error", err)
	}
	clock.Advance(50 * time.Millisecond)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after the error", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.22:9494"})
}

func TestPeerFinderLeaderBypassesCache(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	c.putPod(t, servingPod(thirdPod, "10.0.0.3"))
	f := newPeerFinder(t, c, func(o *PeerOptions) { o.CacheTTL = time.Hour })
	ctx := context.Background()

	p, ok, err := f.Current(ctx)
	wantLeader(t, "Current", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.2:9494"})
	c.setHolder(t, thirdPod)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current from the cache", p, ok, err, Peer{Name: otherPod, Addr: "10.0.0.2:9494"})
	// Leader always asks, and its answer refreshes the cache.
	p, ok, err = f.Leader(ctx)
	wantLeader(t, "Leader", p, ok, err, Peer{Name: thirdPod, Addr: "10.0.0.3:9494"})
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after Leader", p, ok, err, Peer{Name: thirdPod, Addr: "10.0.0.3:9494"})
	if n := c.leaseGets.Load(); n != 2 {
		t.Fatalf("lease reads = %d; want 2", n)
	}

	// An older result does not replace a newer one.
	old := peerLookup{at: time.Now().Add(-time.Minute), ok: true, peer: Peer{Name: otherPod, Addr: "10.0.0.2:9494"}}
	f.store(old, nil)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after storing an older result", p, ok, err, Peer{Name: thirdPod, Addr: "10.0.0.3:9494"})
}

func TestPeerFinderCurrentSharesOneLookup(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	c.client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return false, nil, nil
	})
	f := newPeerFinder(t, c, func(o *PeerOptions) { o.CacheTTL = time.Hour })
	want := Peer{Name: otherPod, Addr: "10.0.0.2:9494"}

	// The caller that starts the lookup gives up; the lookup goes on.
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() {
		_, _, err := f.Current(ctx)
		first <- err
	}()
	<-entered
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Current of the cancelled caller = %v; want context.Canceled", err)
		}
	case <-time.After(waitTimeout):
		t.Fatal("Current did not return when its context was cancelled")
	}

	const callers = 20
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, ok, err := f.Current(context.Background())
			if err != nil || !ok || p != want {
				errs <- errors.New("unexpected result")
			}
		}()
	}
	time.Sleep(20 * time.Millisecond) // let the callers join the lookup
	close(release)
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if l, p := c.leaseGets.Load(), c.podGets.Load(); l != 1 || p != 1 {
		t.Fatalf("%d concurrent callers read the lease %d and the pod %d times; want 1 each", callers+1, l, p)
	}
}

func TestPeerFinderInvalidate(t *testing.T) {
	c := newPeerCluster()
	c.setHolder(t, otherPod)
	c.putPod(t, servingPod(otherPod, "10.0.0.2"))
	f := newPeerFinder(t, c, func(o *PeerOptions) { o.PollInterval, o.CacheTTL = 100*time.Millisecond, time.Hour })
	clock := useFakeClock(f)
	ctx := context.Background()
	two := Peer{Name: otherPod, Addr: "10.0.0.2:9494"}

	p, ok, err := f.Current(ctx)
	wantLeader(t, "Current", p, ok, err, two)

	// Another peer than the cached one changes nothing.
	f.Invalidate(Peer{Name: thirdPod, Addr: "10.0.0.3:9494"})
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after invalidating another peer", p, ok, err, two)

	// The cached peer is dropped, and the lookup waits for the poll interval.
	clock.Advance(40 * time.Millisecond)
	f.Invalidate(two)
	p, ok, err = f.Current(ctx)
	wantNoLeader(t, "Current right after Invalidate", p, ok, err)
	clock.Advance(59 * time.Millisecond)
	p, ok, err = f.Current(ctx)
	wantNoLeader(t, "Current within the poll interval", p, ok, err)
	if n := c.leaseGets.Load(); n != 1 {
		t.Fatalf("lease reads = %d; want 1", n)
	}
	clock.Advance(time.Millisecond)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after the poll interval", p, ok, err, two)
	if n := c.leaseGets.Load(); n != 2 {
		t.Fatalf("lease reads = %d; want 2", n)
	}

	// An old cached peer is looked up again at once.
	clock.Advance(time.Minute)
	f.Invalidate(two)
	p, ok, err = f.Current(ctx)
	wantLeader(t, "Current after invalidating an old result", p, ok, err, two)
	if n := c.leaseGets.Load(); n != 3 {
		t.Fatalf("lease reads = %d; want 3", n)
	}
}

// ---- with the elector -------------------------------------------------------

// TestPeerFinderHandover plays the handover of design A, step 4: the leader
// releases the lease and waits for its successor, which serves only once it
// labelled its pod.
func TestPeerFinderHandover(t *testing.T) {
	client := fake.NewSimpleClientset()
	a := newElector(t, client, testPod, shortTimings(), nil)
	b := newElector(t, client, otherPod, shortTimings(), nil)
	for _, name := range []string{testPod, otherPod} {
		p := servingPod(name, "10.0.0.1")
		delete(p.Labels, LeaderLabel)
		if name == otherPod {
			p.Status.PodIP, p.Status.PodIPs = "10.0.0.2", []corev1.PodIP{{IP: "10.0.0.2"}}
		}
		if _, err := client.CoreV1().Pods(testNamespace).Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	finder := func(e *Elector) *PeerFinder {
		o := e.PeerOptions()
		o.PodNamespace, o.Port, o.PollInterval, o.Log = testNamespace, peerPort, 5*time.Millisecond, testLogger(t)
		f, err := NewPeerFinder(o)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	fa, fb := finder(a), finder(b)
	setLabel := func(pod string, on bool) {
		t.Helper()
		p := getPod(t, client, pod)
		if on {
			p.Labels[LeaderLabel] = leaderLabelValue
		} else {
			delete(p.Labels, LeaderLabel)
		}
		if _, err := client.CoreV1().Pods(testNamespace).Update(context.Background(), p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	ca := start(t, a, true)
	ca.waitLeading(t)
	setLabel(testPod, true)
	cb := start(t, b, true)
	waitFor(t, "b to observe a as leader", func() bool { return b.Leader() == testPod })

	ctx := context.Background()
	p, ok, err := fa.Leader(ctx)
	wantNoLeader(t, "a's finder while a leads", p, ok, err)
	p, ok, err = fb.Leader(ctx)
	wantLeader(t, "b's finder while a leads", p, ok, err, Peer{Name: testPod, Addr: "10.0.0.1:9494"})

	// a hands over: it releases the lease but keeps its label, and waits.
	wctx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	if err := ca.stop(t); err != nil {
		t.Fatalf("a: Run = %v", err)
	}
	ch := waitInBackground(wctx, fa)
	cb.waitLeading(t)
	waitFor(t, "a's finder to see b's lease", func() bool {
		r := fa.lookup(ctx)
		return strings.Contains(r.reason, "does not carry")
	})
	select {
	case r := <-ch:
		t.Fatalf("WaitForLeader returned %+v, %v before b served", r.p, r.err)
	default:
	}
	// b's registry synced: it labels its pod and serves.
	setLabel(otherPod, true)
	r := receive(t, ch)
	if r.err != nil || r.p != (Peer{Name: otherPod, Addr: "10.0.0.2:9494"}) {
		t.Fatalf("a's WaitForLeader = %+v, %v", r.p, r.err)
	}
	p, ok, err = fb.Leader(ctx)
	wantNoLeader(t, "b's finder while b leads", p, ok, err)
	if err := cb.stop(t); err != nil {
		t.Fatalf("b: Run = %v", err)
	}
}
