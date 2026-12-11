// Package fake is an engine provider that runs in-process fake Quack engines
// (quacktest servers). It is used by integration tests and the demo mode
// ("provider.type: fake" is not exposed in configuration).
package fake

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"quackmux/internal/config"
	"quackmux/internal/engine"
	"quackmux/internal/quacktest"
)

// Provider launches quacktest servers.
type Provider struct {
	// StartDelay delays readiness (simulates pod start-up).
	StartDelay time.Duration
	// FailLaunch makes Launch fail with this error.
	FailLaunch error
	// NeverReady keeps launched engines in PhaseStarting.
	NeverReady bool
	// Permanent makes the provider behave like the static provider: it
	// cannot launch, and Terminate keeps the engine.
	Permanent bool
	// FailRecord makes RecordBaseline fail with this error.
	FailRecord error
	// OnLaunch, if set, prepares the server of every launched engine before
	// it becomes ready (databases of its init SQL, scripted failures).
	OnLaunch func(id string, srv *quacktest.Server)

	mu        sync.Mutex
	instances map[string]*entry
	events    chan engine.Instance
	seq       atomic.Int64
	launches  atomic.Int64
	fenced    atomic.Int64
	claims    map[string]engine.Key
	requests  map[string]engine.LaunchRequest
	synced    chan struct{}
}

type entry struct {
	inst   engine.Instance
	server *quacktest.Server
}

// New creates a fake provider.
func New() *Provider {
	return &Provider{
		instances: map[string]*entry{},
		events:    make(chan engine.Instance, 1024),
		claims:    map[string]engine.Key{},
		requests:  map[string]engine.LaunchRequest{},
		synced:    make(chan struct{}),
	}
}

// Name implements engine.Provider.
func (p *Provider) Name() string { return "fake" }

// CanLaunch implements engine.Provider.
func (p *Provider) CanLaunch() bool { return !p.Permanent }

// AddReady registers a running engine (like a static engine, or one found at
// start-up) and returns its server.
func (p *Provider) AddReady(id string, key engine.Key, token string) *quacktest.Server {
	srv := quacktest.NewServer(token)
	p.mu.Lock()
	p.instances[id] = &entry{server: srv, inst: engine.Instance{
		ID: id, Key: key, ProfileName: key.Profile, Phase: engine.PhaseReady, Endpoint: srv.URL(),
		Token: token, CreatedAt: time.Now(),
	}}
	p.mu.Unlock()
	return srv
}

// Emit sends a provider event for an engine with the given phase (tests).
func (p *Provider) Emit(id string, phase engine.Phase, msg string) {
	p.mu.Lock()
	e := p.instances[id]
	p.mu.Unlock()
	if e == nil {
		return
	}
	inst := e.inst
	inst.Phase, inst.Message = phase, msg
	p.events <- inst
}

// SetPhase changes the phase an instance is listed with, without an event
// (tests: an engine that a restarted gateway finds while it is not ready).
func (p *Provider) SetPhase(id string, phase engine.Phase) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.instances[id]; e != nil {
		e.inst.Phase = phase
	}
}

// NewID implements engine.Provider.
func (p *Provider) NewID(key engine.Key, warm bool) string {
	n := p.seq.Add(1)
	if warm {
		return fmt.Sprintf("fake-warm-%d", n)
	}
	return fmt.Sprintf("fake-%s-%d", key.ShareLevel, n)
}

// SpecHash implements engine.Provider.
func (p *Provider) SpecHash(name string, prof config.Profile) string {
	return engine.HashJSON(struct {
		Name    string
		Profile config.Profile
	}{name, prof})
}

// Run implements engine.Provider.
func (p *Provider) Run(ctx context.Context) error {
	close(p.synced)
	<-ctx.Done()
	return ctx.Err()
}

// WaitSynced implements engine.Provider.
func (p *Provider) WaitSynced(ctx context.Context) error {
	select {
	case <-p.synced:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// List implements engine.Provider.
func (p *Provider) List(context.Context) ([]engine.Instance, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]engine.Instance, 0, len(p.instances))
	for _, e := range p.instances {
		out = append(out, e.inst)
	}
	return out, nil
}

// Launch implements engine.Provider. Like the real providers it checks the
// fence of the request right before the instance is created, and creates
// nothing if it reports false.
func (p *Provider) Launch(ctx context.Context, req engine.LaunchRequest) (engine.Instance, error) {
	if p.FailLaunch != nil {
		return engine.Instance{}, p.FailLaunch
	}
	if req.Fence != nil && !req.Fence() {
		p.fenced.Add(1)
		return engine.Instance{}, engine.ErrNotLeader
	}
	p.launches.Add(1)
	srv := quacktest.NewServer(req.Token)
	if p.OnLaunch != nil {
		p.OnLaunch(req.ID, srv)
	}
	inst := engine.Instance{
		ID: req.ID, Key: req.Key, Warm: req.Warm, ProfileName: req.ProfileName, SpecHash: req.SpecHash,
		Phase: engine.PhaseStarting, Token: req.Token, User: req.User, CreatedAt: time.Now(),
	}
	p.mu.Lock()
	p.instances[req.ID] = &entry{inst: inst, server: srv}
	p.requests[req.ID] = req
	delay := p.StartDelay
	p.mu.Unlock()
	if !p.NeverReady {
		go func() {
			if delay > 0 {
				time.Sleep(delay)
			}
			p.mu.Lock()
			e := p.instances[req.ID]
			if e == nil {
				p.mu.Unlock()
				return
			}
			e.inst.Phase = engine.PhaseReady
			e.inst.Endpoint = srv.URL()
			ready := e.inst
			p.mu.Unlock()
			p.events <- ready
		}()
	}
	return inst, nil
}

// Claim implements engine.Provider.
func (p *Provider) Claim(_ context.Context, id string, key engine.Key, user string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.instances[id]
	if e == nil {
		return fmt.Errorf("unknown engine %s", id)
	}
	e.inst.Key, e.inst.Warm, e.inst.User = key, false, user
	p.claims[id] = key
	return nil
}

// Terminate implements engine.Provider.
func (p *Provider) Terminate(_ context.Context, id, reason string) error {
	if p.Permanent {
		return nil
	}
	p.mu.Lock()
	e := p.instances[id]
	delete(p.instances, id)
	p.mu.Unlock()
	if e == nil {
		// Like the real providers: an engine without an instance (a failed
		// launch, or one deleted already) is reported gone.
		p.events <- engine.Instance{ID: id, Phase: engine.PhaseGone, Message: reason}
		return nil
	}
	e.server.Close()
	gone := e.inst
	gone.Phase, gone.Message = engine.PhaseGone, reason
	p.events <- gone
	return nil
}

// Events implements engine.Provider.
func (p *Provider) Events() <-chan engine.Instance { return p.events }

// Server returns the fake server behind an engine (tests).
// SetStartDelay changes StartDelay while engines may be launching.
func (p *Provider) SetStartDelay(d time.Duration) {
	p.mu.Lock()
	p.StartDelay = d
	p.mu.Unlock()
}

func (p *Provider) Server(id string) *quacktest.Server {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.instances[id]; e != nil {
		return e.server
	}
	return nil
}

// Request returns the launch request of an engine (tests: the profile it
// was started with).
func (p *Provider) Request(id string) (engine.LaunchRequest, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	req, ok := p.requests[id]
	return req, ok
}

// Launches counts the Launch calls that created an instance.
func (p *Provider) Launches() int { return int(p.launches.Load()) }

// FencedLaunches counts the Launch calls that the fence of the request
// refused (engine.LaunchRequest.Fence).
func (p *Provider) FencedLaunches() int { return int(p.fenced.Load()) }

// IDs lists live engine ids.
func (p *Provider) IDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.instances))
	for id := range p.instances {
		out = append(out, id)
	}
	return out
}

// Crash simulates an engine that disappears (pod deleted or node lost).
func (p *Provider) Crash(id string) {
	p.mu.Lock()
	e := p.instances[id]
	delete(p.instances, id)
	p.mu.Unlock()
	if e == nil {
		return
	}
	e.server.Close()
	gone := e.inst
	gone.Phase, gone.Message = engine.PhaseGone, "crashed"
	p.events <- gone
}

var _ engine.BaselineRecorder = (*Provider)(nil)

// RecordBaseline implements engine.BaselineRecorder: the instance carries
// the databases from now on, also to a provider that adopts it.
func (p *Provider) RecordBaseline(_ context.Context, id string, databases []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.FailRecord != nil {
		return p.FailRecord
	}
	e := p.instances[id]
	if e == nil {
		return fmt.Errorf("fake: no engine %s", id)
	}
	e.inst.Baseline = slices.Clone(databases)
	return nil
}

// Adopt hands an existing instance (as if found at start-up) to the provider.
// It is used to simulate a gateway restart: a second gateway is built on a
// provider that already owns the engines of the first.
func (p *Provider) Adopt(from *Provider) {
	from.mu.Lock()
	defer from.mu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, e := range from.instances {
		p.instances[id] = e
	}
	from.instances = map[string]*entry{}
}
