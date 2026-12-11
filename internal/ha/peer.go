package ha

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

// Defaults for unset fields of PeerOptions.
const (
	// DefaultPeerPollInterval is how often WaitForLeader reads the lease
	// while no other replica serves.
	DefaultPeerPollInterval = 250 * time.Millisecond
	// DefaultPeerCacheTTL is how long Current reuses a serving leader it
	// found before it reads the lease again.
	DefaultPeerCacheTTL = time.Second
	// DefaultPeerRequestTimeout bounds each request to the API server.
	DefaultPeerRequestTimeout = 2 * time.Second
)

// Peer is another gateway replica that serves Quack traffic as the leader.
type Peer struct {
	// Name is the name of its pod, which is its identity in the lease.
	Name string
	// Addr is the address of its Quack listener: the pod IP and the port of
	// server.listen, joined with net.JoinHostPort (an IPv6 address is put in
	// brackets), so it can be dialled or put into a URL as it is.
	Addr string
}

// PeerOptions configure a PeerFinder. Elector.PeerOptions fills in the
// fields that describe the lease and this replica.
type PeerOptions struct {
	// Client reads the lease and the pod of its holder. It needs "get" on
	// leases in LeaseNamespace and "get" on pods in PodNamespace; the Role of
	// deploy/kubernetes/base/rbac.yaml (and of the Helm chart) grants both
	// wherever leader election works. Required.
	Client kubernetes.Interface
	// LeaseNamespace is the namespace of the lease: ha.namespace, else the
	// engine namespace (the namespace the Elector uses). Required.
	LeaseNamespace string
	// LeaseName is the name of the lease (default DefaultLeaseName).
	LeaseName string
	// PodNamespace is the namespace of the gateway pods (OwnPod); the lease
	// holder's pod is looked up there. Required.
	PodNamespace string
	// Identity is this replica's identity in the lease, its pod name. A lease
	// that this replica holds names no peer. Default: DefaultIdentity.
	Identity string
	// Port is the port of the Quack listener (server.listen, see
	// ListenPort). All replicas run with the same configuration, so the
	// leader listens on the same port. Required (1 to 65535).
	Port int
	// PollInterval is how often WaitForLeader reads the lease, and how long
	// a result without a serving leader (or a failed lookup) is reused
	// (default DefaultPeerPollInterval).
	PollInterval time.Duration
	// CacheTTL is how long Current reuses a serving leader it found (default
	// DefaultPeerCacheTTL). It bounds how long Current may still name a
	// leader that stopped serving; Invalidate shortens it.
	CacheTTL time.Duration
	// RequestTimeout bounds each request to the API server (default
	// DefaultPeerRequestTimeout).
	RequestTimeout time.Duration
	// Log receives changes of the serving leader and lookup errors; nil
	// discards them.
	Log *slog.Logger
}

// PeerOptions returns options for a PeerFinder that reads the lease of e on
// behalf of e's own replica: Client, LeaseNamespace, LeaseName and Identity
// are set. The caller adds PodNamespace (OwnPod), Port (ListenPort of
// server.listen) and Log.
func (e *Elector) PeerOptions() PeerOptions {
	return PeerOptions{Client: e.client, LeaseNamespace: e.namespace, LeaseName: e.name, Identity: e.identity}
}

// PeerFinder finds the gateway replica that serves Quack traffic, so that a
// replica which does not serve can pass requests on to it: a leader that
// hands over (it released the lease, so its Elector no longer observes it)
// waits for its successor, and a follower relays to the leader.
//
// It reads the lease and, when another replica H holds it, the pod H. That
// pod serves only if it carries LeaderLabel=true (H labels its pod once it
// serves, see Labeler), its Ready condition is true, it is not being deleted
// (no deletionTimestamp) and it has a pod IP. The lease alone is not enough:
// a new leader holds it before its engine registry has synced.
//
// Leader checks once, Current answers from a short-lived cache, and
// WaitForLeader polls until a peer serves. Concurrent callers of Current and
// WaitForLeader share one lookup at a time, so many requests and many
// waiters cause one pair of API requests per CacheTTL or PollInterval at
// most. Methods are safe for concurrent use.
type PeerFinder struct {
	client         kubernetes.Interface
	leaseNamespace string
	leaseName      string
	podNamespace   string
	identity       string
	port           string
	poll           time.Duration
	ttl            time.Duration
	requestTimeout time.Duration
	log            *slog.Logger
	// now is the clock of the cache (tests replace it).
	now func() time.Time

	mu sync.Mutex
	// cached is the newest completed lookup (nil before the first one).
	cached *peerLookup
	// inflight is the shared lookup that is under way, if any.
	inflight *peerCall
	// logged describes the state that was logged last.
	logged string
}

// peerLookup is the result of one lookup.
type peerLookup struct {
	// at is when the lookup started; its age counts from there.
	at   time.Time
	peer Peer
	ok   bool
	// reason says why no peer serves (ok false, err nil).
	reason string
	err    error
}

// peerCall is a lookup that concurrent callers share.
type peerCall struct {
	done chan struct{}
	res  peerLookup // written before done is closed
}

// NewPeerFinder validates the options and creates a PeerFinder. It does not
// contact the Kubernetes API.
func NewPeerFinder(o PeerOptions) (*PeerFinder, error) {
	if o.Client == nil {
		return nil, errors.New("ha: the peer finder needs a Kubernetes client")
	}
	leaseNS := strings.TrimSpace(o.LeaseNamespace)
	if leaseNS == "" {
		return nil, errors.New("ha: the peer finder needs the namespace of the lease")
	}
	if errs := validation.IsDNS1123Label(leaseNS); len(errs) > 0 {
		return nil, fmt.Errorf("ha: invalid lease namespace %q: %s", leaseNS, strings.Join(errs, "; "))
	}
	name := strings.TrimSpace(o.LeaseName)
	if name == "" {
		name = DefaultLeaseName
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return nil, fmt.Errorf("ha: invalid lease name %q: %s", name, strings.Join(errs, "; "))
	}
	podNS := strings.TrimSpace(o.PodNamespace)
	if podNS == "" {
		return nil, errors.New("ha: the peer finder needs the namespace of the gateway pods (" + PodNamespaceEnv + ")")
	}
	if errs := validation.IsDNS1123Label(podNS); len(errs) > 0 {
		return nil, fmt.Errorf("ha: invalid pod namespace %q: %s", podNS, strings.Join(errs, "; "))
	}
	identity := strings.TrimSpace(o.Identity)
	if identity == "" {
		var err error
		if identity, err = DefaultIdentity(); err != nil {
			return nil, err
		}
	}
	if o.Port < 1 || o.Port > 65535 {
		return nil, fmt.Errorf("ha: invalid port %d of the Quack listener for peers (1 to 65535)", o.Port)
	}
	durations := []struct {
		name string
		d    *time.Duration
		def  time.Duration
	}{
		{"poll interval", &o.PollInterval, DefaultPeerPollInterval},
		{"cache TTL", &o.CacheTTL, DefaultPeerCacheTTL},
		{"request timeout", &o.RequestTimeout, DefaultPeerRequestTimeout},
	}
	for _, d := range durations {
		switch {
		case *d.d < 0:
			return nil, fmt.Errorf("ha: negative %s of the peer finder: %s", d.name, *d.d)
		case *d.d == 0:
			*d.d = d.def
		}
	}
	log := o.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &PeerFinder{
		client:         o.Client,
		leaseNamespace: leaseNS,
		leaseName:      name,
		podNamespace:   podNS,
		identity:       identity,
		port:           strconv.Itoa(o.Port),
		poll:           o.PollInterval,
		ttl:            o.CacheTTL,
		requestTimeout: o.RequestTimeout,
		log:            log.With("component", "ha", "lease", leaseNS+"/"+name, "identity", identity),
		now:            time.Now,
	}, nil
}

// ListenPort returns the port of a listen address such as server.listen
// (":9494", "0.0.0.0:9494", "[::]:9494"), for PeerOptions.Port. An address
// without a fixed port (":0") is an error: a peer could not be reached.
func ListenPort(listen string) (int, error) {
	_, p, err := net.SplitHostPort(strings.TrimSpace(listen))
	if err != nil {
		return 0, fmt.Errorf("ha: listen address %q: %w", listen, err)
	}
	n, err := net.LookupPort("tcp", p)
	if err != nil {
		return 0, fmt.Errorf("ha: listen address %q: %w", listen, err)
	}
	if n < 1 || n > 65535 {
		return 0, fmt.Errorf("ha: listen address %q has no fixed port, which peers need", listen)
	}
	return n, nil
}

// Lease returns "namespace/name" of the lease.
func (f *PeerFinder) Lease() string { return f.leaseNamespace + "/" + f.leaseName }

// Leader checks once, without the cache, whether another replica serves as
// the leader, and returns it. ok is false without an error when the lease
// does not exist, names no holder, is held by this replica, or the holder's
// pod does not serve (it is missing, lacks LeaderLabel, is not Ready, is
// being deleted or has no pod IP). err reports a failed request to the API
// server or the end of ctx. The result also refreshes the cache of Current.
func (f *PeerFinder) Leader(ctx context.Context) (p Peer, ok bool, err error) {
	r := f.lookup(ctx)
	if ctx.Err() == nil {
		// A lookup that the end of ctx cut short says nothing about the
		// lease.
		f.store(r, nil)
	}
	return r.peer, r.ok, r.err
}

// Current is Leader from a cache, for callers that need the leader for many
// requests (a follower that relays them): a serving leader is reused for
// CacheTTL, and a result without one, or a failed lookup, for PollInterval
// (see also Invalidate). Concurrent callers share one lookup, which runs on
// even if the ctx of the caller that started it ends; ctx only bounds how
// long Current waits for it.
func (f *PeerFinder) Current(ctx context.Context) (p Peer, ok bool, err error) {
	r, err := f.get(ctx, f.ttl)
	if err != nil {
		return Peer{}, false, err
	}
	return r.peer, r.ok, r.err
}

// Invalidate reports that p did not work: a relay to it failed, or it
// answered that it does not lead. If the cache still names p, Current and
// WaitForLeader stop returning it, and the next lookup runs once the cached
// result is PollInterval old (at once if it is older). So requests that keep
// failing cause one lookup per PollInterval at most, and a caller that
// waits with WaitForLeader does not spin on a peer that does not answer.
func (f *PeerFinder) Invalidate(p Peer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cached == nil || !f.cached.ok || f.cached.peer != p {
		return
	}
	r := *f.cached
	r.peer, r.ok = Peer{}, false
	r.reason = "the leader " + p.Name + " at " + p.Addr + " did not work for a request"
	f.cached = &r
}

// WaitForLeader polls the lease every PollInterval until another replica
// serves as the leader, and returns it. It checks at once, using a result
// that is less than PollInterval old. Failed lookups are logged and polling
// goes on. When ctx ends first, it returns an error that wraps
// context.Cause(ctx) and names why no peer served at the last lookup.
func (f *PeerFinder) WaitForLeader(ctx context.Context) (Peer, error) {
	var last peerLookup
	for {
		r, err := f.get(ctx, f.poll)
		if err != nil {
			return Peer{}, f.waitError(ctx, last)
		}
		if r.ok {
			return r.peer, nil
		}
		last = r
		t := time.NewTimer(f.poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return Peer{}, f.waitError(ctx, last)
		case <-t.C:
		}
	}
}

// waitError describes why WaitForLeader gave up.
func (f *PeerFinder) waitError(ctx context.Context, last peerLookup) error {
	const msg = "ha: no other replica serves as the leader of lease %s: %w"
	switch {
	case last.err != nil:
		return fmt.Errorf(msg+" (last lookup failed: %v)", f.Lease(), context.Cause(ctx), last.err)
	case last.reason != "":
		return fmt.Errorf(msg+" (%s)", f.Lease(), context.Cause(ctx), last.reason)
	}
	return fmt.Errorf(msg, f.Lease(), context.Cause(ctx))
}

// get returns the cached lookup if it is younger than maxAge (PollInterval
// at most without a serving leader), and otherwise joins or starts a shared
// lookup. err is set only if ctx ended before the lookup completed.
func (f *PeerFinder) get(ctx context.Context, maxAge time.Duration) (peerLookup, error) {
	f.mu.Lock()
	if r := f.cached; r != nil {
		limit := maxAge
		if !r.ok {
			limit = min(limit, f.poll)
		}
		if f.now().Sub(r.at) < limit {
			f.mu.Unlock()
			return *r, nil
		}
	}
	c := f.inflight
	if c == nil {
		c = &peerCall{done: make(chan struct{})}
		f.inflight = c
		// The lookup must not end with the ctx of the caller that happens
		// to start it: the others wait for it too. RequestTimeout bounds it.
		go f.run(context.WithoutCancel(ctx), c)
	}
	f.mu.Unlock()
	select {
	case <-c.done:
		return c.res, nil
	case <-ctx.Done():
		return peerLookup{}, fmt.Errorf("ha: looking up the leader of lease %s: %w", f.Lease(), context.Cause(ctx))
	}
}

// run performs the shared lookup c.
func (f *PeerFinder) run(ctx context.Context, c *peerCall) {
	c.res = f.lookup(ctx)
	f.store(c.res, c)
	close(c.done)
}

// store caches r unless a newer lookup is cached already, and logs a change
// of the serving leader. done, if set, is the shared lookup that produced r
// and ends with it.
func (f *PeerFinder) store(r peerLookup, done *peerCall) {
	var state string
	switch {
	case r.err != nil:
		state = "error: " + r.err.Error()
	case r.ok:
		state = "serving: " + r.peer.Name + " " + r.peer.Addr
	default:
		state = "none: " + r.reason
	}
	f.mu.Lock()
	if done != nil && f.inflight == done {
		f.inflight = nil
	}
	if f.cached != nil && r.at.Before(f.cached.at) {
		f.mu.Unlock()
		return
	}
	f.cached = &r
	changed := state != f.logged
	f.logged = state
	f.mu.Unlock()
	if !changed {
		return
	}
	switch {
	case r.err != nil:
		f.log.Warn("looking up the serving leader failed", "err", r.err)
	case r.ok:
		f.log.Info("found the serving leader", "leader", r.peer.Name, "addr", r.peer.Addr)
	default:
		f.log.Debug("no other replica serves as the leader", "reason", r.reason)
	}
}

// lookup reads the lease and the pod of its holder once.
func (f *PeerFinder) lookup(ctx context.Context) peerLookup {
	r := peerLookup{at: f.now()}
	if ctx.Err() != nil {
		r.err = fmt.Errorf("ha: looking up the leader of lease %s: %w", f.Lease(), context.Cause(ctx))
		return r
	}
	ctx, cancel := context.WithTimeout(ctx, f.requestTimeout)
	defer cancel()
	lease, err := f.client.CoordinationV1().Leases(f.leaseNamespace).Get(ctx, f.leaseName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		r.reason = "lease " + f.Lease() + " does not exist"
		return r
	case err != nil:
		r.err = fmt.Errorf("ha: read lease %s: %w", f.Lease(), err)
		return r
	}
	var holder string
	if h := lease.Spec.HolderIdentity; h != nil {
		holder = strings.TrimSpace(*h)
	}
	switch {
	case holder == "":
		r.reason = "lease " + f.Lease() + " has no holder"
		return r
	case holder == f.identity:
		r.reason = "this replica holds lease " + f.Lease()
		return r
	case len(validation.IsDNS1123Subdomain(holder)) > 0:
		r.reason = fmt.Sprintf("the holder %q of lease %s is no pod name", holder, f.Lease())
		return r
	}
	pod, err := f.client.CoreV1().Pods(f.podNamespace).Get(ctx, holder, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		r.reason = "the pod " + f.podNamespace + "/" + holder + " of the lease holder does not exist"
		return r
	case err != nil:
		r.err = fmt.Errorf("ha: read pod %s/%s of the holder of lease %s: %w", f.podNamespace, holder, f.Lease(), err)
		return r
	}
	r.peer, r.reason = servingPeer(pod, f.port)
	r.ok = r.reason == ""
	return r
}

// servingPeer returns the peer of a leader's pod, or why the pod does not
// serve.
func servingPeer(pod *corev1.Pod, port string) (Peer, string) {
	name := "pod " + pod.Namespace + "/" + pod.Name
	switch {
	case pod.DeletionTimestamp != nil:
		return Peer{}, name + " is being deleted"
	case pod.Labels[LeaderLabel] != leaderLabelValue:
		return Peer{}, name + " does not carry " + LeaderLabel + "=" + leaderLabelValue + " (not serving yet)"
	case !podReady(pod):
		return Peer{}, name + " is not ready"
	}
	ip := strings.TrimSpace(pod.Status.PodIP)
	if ip == "" && len(pod.Status.PodIPs) > 0 {
		ip = strings.TrimSpace(pod.Status.PodIPs[0].IP)
	}
	if ip == "" {
		return Peer{}, name + " has no pod IP"
	}
	addr, err := netip.ParseAddr(ip)
	if err != nil || addr.Zone() != "" {
		return Peer{}, fmt.Sprintf("%s has an invalid pod IP %q", name, ip)
	}
	return Peer{Name: pod.Name, Addr: net.JoinHostPort(addr.Unmap().String(), port)}, ""
}

// podReady reports whether the Ready condition of the pod is true.
func podReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
