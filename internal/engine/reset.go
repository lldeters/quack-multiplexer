package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Resetting an engine when it becomes idle (profiles.<name>.resetOnIdle).
//
// An ATTACH on a DuckDB engine holds for the whole instance, not for one
// connection, and USER, GROUP and SERVER engines outlive their sessions: what
// one session attached, every later session on the engine sees. A Quack
// client that attaches the engine takes over the definitions of all its
// databases, and one it cannot bind (an Iceberg catalog attached with
// TABLE_RESOLUTION 'lazy' lists its tables with a column of type UNKNOWN)
// makes every later ATTACH fail.
//
// With resetOnIdle the gateway lists the databases of an engine once it is
// ready, before any session reaches it (the baseline, recorded on the
// instance where the provider can, so that it survives a gateway restart).
// Providers report an engine ready once its server answers, which may be
// before its post-start SQL is done: what the init SQL attaches is in the
// baseline, what the post-start SQL attaches may not be. On a hardened
// engine the listing waits for the hardening (the authorization macro
// refuses every request until then).
// When the last session of the engine ended and nothing is reserved or in
// flight, the gateway detaches every database that is not in the baseline,
// on a control connection of its own; new sessions of the engine wait for
// it. An engine whose reset fails, or whose baseline is unknown or no longer
// complete, is terminated instead: a new engine is clean. Sessions that are
// open at the same time still see each other's databases.

// DatabaseResetter lists and detaches the databases of an engine on a
// control connection (implemented by upstream.Client).
type DatabaseResetter interface {
	Databases(ctx context.Context, endpoint, token string) ([]string, error)
	DetachDatabases(ctx context.Context, endpoint, token string, names []string) error
}

// BaselineRecorder is implemented by providers that can record the baseline
// databases of an engine on its instance (Instance.Baseline), so that a
// restarted gateway still knows them.
type BaselineRecorder interface {
	RecordBaseline(ctx context.Context, id string, databases []string) error
}

const (
	// baselineTimeout bounds one listing of the baseline. A listing that
	// fails is repeated baselineRetry later until the engine's startup
	// timeout fails it.
	baselineTimeout = 30 * time.Second
	baselineRetry   = time.Second
	// baselineMessage starts the message of an engine whose databases could
	// not be listed yet.
	baselineMessage = "reset: listing the databases of the new engine failed (resetOnIdle): "
	// resetTimeout bounds a whole reset: a listing, the DETACH statements
	// and a second listing.
	resetTimeout = time.Minute
)

// Results of a reset (quackmux_engine_resets_total{result}).
const (
	resetClean    = "clean"    // nothing to detach
	resetDetached = "detached" // databases detached
	resetFailed   = "failed"   // the reset failed; the engine was terminated
	// resetUnknown: the baseline of the engine is not known (it was started
	// without resetOnIdle or by a gateway that could not record it); the
	// engine was terminated.
	resetUnknown = "unknown_baseline"
)

// errStaleLease aborts a reset of a gateway that lost its leader lease:
// another replica may serve the engine by now.
var errStaleLease = errors.New("the leader lease is no longer fresh")

// Adoption of a session that was opened before this gateway process (or the
// replica it took over from) knew it; see AttachAdopted.
var (
	// ErrEngineResetting: the engine is being reset; adopt it once that is
	// over.
	ErrEngineResetting = errors.New("the engine is being reset")
	// ErrEngineWasReset: a reset detached databases of the engine after the
	// session was opened, perhaps the session's own.
	ErrEngineWasReset = errors.New("the engine was reset since the session was opened (resetOnIdle)")
)

// SetDatabaseResetter wires the control connection for resetOnIdle. Without
// it, profiles with resetOnIdle behave as if it were off.
func (m *Manager) SetDatabaseResetter(r DatabaseResetter) { m.dbs = r }

// resetsOnIdle reports whether the engine is reset when it becomes idle:
// an engine of a profile with resetOnIdle that sessions share or reuse.
func (m *Manager) resetsOnIdle(e *engine) bool {
	p, ok := m.cfg.Profiles[e.ProfileName]
	return ok && p.ResetOnIdle && m.dbs != nil && m.prov.CanLaunch() && !e.Warm &&
		e.Key.ShareLevel != ShareConnection
}

// takeBaseline lists the databases of an engine that the provider reported
// ready, records them on the instance and then lets the engine take
// sessions. A listing that fails is repeated while the engine is starting:
// a hardened engine refuses it until its post-start SQL hardened it. An
// engine whose databases cannot be listed within its startup timeout fails.
func (m *Manager) takeBaseline(e *engine, endpoint, token string) {
	m.mu.Lock()
	limit := m.cfg.EngineStartupTimeout(e.ProfileName)
	deadline := e.startedAt().Add(limit)
	m.mu.Unlock()
	var names []string
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			time.Sleep(baselineRetry)
		}
		ctx, cancel := context.WithTimeout(context.Background(), baselineTimeout)
		list, err := m.dbs.Databases(ctx, endpoint, token)
		cancel()
		if err == nil {
			names = list
			break
		}
		m.mu.Lock()
		if m.engines[e.ID] != e || e.State != StateStarting {
			e.baselining = false
			m.mu.Unlock()
			return
		}
		e.Message = baselineMessage + err.Error()
		if now := m.now(); now.After(deadline) {
			e.baselining = false
			msg := fmt.Sprintf("startup timeout after %s: %s", limit, e.Message)
			m.setFailedLocked(e, now, msg)
			m.terminateLocked(e, msg)
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		if attempt == 0 {
			m.log.Info("the new engine does not list its databases yet (resetOnIdle); trying again until its "+
				"startup timeout", "engine", e.ID, "err", err)
		}
	}
	// Never nil: nil is an unknown baseline (see maybeResetLocked).
	names = append([]string{}, slices.Sorted(slices.Values(names))...)
	if br, ok := m.prov.(BaselineRecorder); ok {
		ctx, cancel := context.WithTimeout(context.Background(), recordTimeout)
		if rerr := br.RecordBaseline(ctx, e.ID, names); rerr != nil {
			m.log.Warn("recording the databases of the engine on it failed; a restarted gateway terminates "+
				"it when it becomes idle instead of resetting it", "engine", e.ID, "err", rerr)
		}
		cancel()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e.baselining = false
	if m.engines[e.ID] != e || e.State != StateStarting {
		return
	}
	if strings.HasPrefix(e.Message, baselineMessage) {
		e.Message = ""
	}
	e.baseline = names
	m.log.Info("engine databases recorded for resetOnIdle", "engine", e.ID, "databases", names)
	m.markReadyLocked(e, m.now())
}

// maybeResetLocked starts the reset of an idle engine that sessions used
// since its last reset. It does nothing for other engines, while the
// leader lease is not fresh, and during the recovery grace of engines this
// process found running (sessions of the previous gateway may still be
// adopted).
func (m *Manager) maybeResetLocked(e *engine, now time.Time) {
	if !e.dirty || e.resetDone != nil || e.State != StateReady || !m.resetsOnIdle(e) ||
		e.Sessions != 0 || e.Reserved != 0 || e.inFlight.Load() != 0 ||
		(e.Recovered && now.Before(e.recoveredUntil)) || (m.fence != nil && !m.fence()) {
		return
	}
	e.dirty = false
	if e.baseline == nil {
		m.countReset(e, resetUnknown)
		m.log.Warn("terminating idle engine: the databases it started with are unknown, so it cannot be reset "+
			"(resetOnIdle)", "engine", e.ID, "key", e.Key.String())
		m.terminateLocked(e, "reset: the databases the engine started with are unknown")
		return
	}
	done := make(chan struct{})
	e.resetDone = done
	go m.reset(e, e.Endpoint, e.Token, e.baseline, done)
}

// leaseFresh reports whether this gateway may still change engines: the
// fence (SetFence) reports true, or there is none.
func (m *Manager) leaseFresh() bool { return m.fence == nil || m.fence() }

// reset detaches the databases of an idle engine that are not in its
// baseline. New sessions of the engine wait until it closes done.
func (m *Manager) reset(e *engine, endpoint, token string, baseline []string, done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	detached, err := m.resetDatabases(ctx, endpoint, token, baseline)
	cancel()
	m.mu.Lock()
	defer m.mu.Unlock()
	e.resetDone = nil
	close(done)
	switch {
	case errors.Is(err, errStaleLease):
		// Not this gateway's engine to change any more; the next leader
		// resets it (it treats every engine it finds as used).
		e.dirty = true
		m.log.Info("engine reset aborted: the leader lease is no longer fresh", "engine", e.ID)
	case err != nil:
		m.countReset(e, resetFailed)
		if m.engines[e.ID] == e && e.State != StateTerminating {
			m.log.Warn("engine reset failed, terminating it", "engine", e.ID, "key", e.Key.String(), "err", err)
			e.resetFailed = true
			m.terminateLocked(e, "reset failed: "+err.Error())
		}
	case len(detached) > 0:
		e.wasReset = true
		m.countReset(e, resetDetached)
		m.log.Info("engine reset: detached the databases that sessions attached", "engine", e.ID,
			"key", e.Key.String(), "databases", detached)
	default:
		m.countReset(e, resetClean)
		m.log.Debug("engine reset: nothing to detach", "engine", e.ID)
	}
}

// resetDatabases lists the databases of an engine, detaches those that are
// not in baseline and checks that they are gone. It returns the detached
// ones. A database of the baseline that is missing is an error: the engine
// cannot get it back. Right before the DETACH statements it checks the
// leader lease again (errStaleLease): the listing may have taken long.
func (m *Manager) resetDatabases(ctx context.Context, endpoint, token string, baseline []string) ([]string, error) {
	current, err := m.dbs.Databases(ctx, endpoint, token)
	if err != nil {
		return nil, fmt.Errorf("listing the databases: %w", err)
	}
	extra := notIn(current, baseline)
	if missing := notIn(baseline, current); len(missing) > 0 {
		return nil, fmt.Errorf("databases the engine started with are gone: %s", strings.Join(missing, ", "))
	}
	if len(extra) == 0 {
		return nil, nil
	}
	if !m.leaseFresh() {
		return nil, errStaleLease
	}
	if err := m.dbs.DetachDatabases(ctx, endpoint, token, extra); err != nil {
		return nil, err
	}
	after, err := m.dbs.Databases(ctx, endpoint, token)
	if err != nil {
		return nil, fmt.Errorf("listing the databases after DETACH: %w", err)
	}
	if left := notIn(after, baseline); len(left) > 0 {
		return nil, fmt.Errorf("still attached after DETACH: %s", strings.Join(left, ", "))
	}
	return extra, nil
}

// notIn returns the names of a that are not in b, sorted and without
// duplicates.
func notIn(a, b []string) []string {
	var out []string
	for _, n := range a {
		if !slices.Contains(b, n) && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

func (m *Manager) countReset(e *engine, result string) {
	if m.met != nil {
		m.met.EngineResets.WithLabelValues(e.ProfileName, result).Inc()
	}
}
