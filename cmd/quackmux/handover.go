package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

// handover takes a replica with leader election out of service when it
// shuts down, before the in-flight requests drain. The Service routes Quack
// traffic to the ready pod that carries the leader label, and falls back to
// a terminating pod that still serves (is ready) while no ready pod carries
// it (kube-proxy since Kubernetes 1.28). So the order is make-before-break:
//
//  1. A leader that serves holds on (hold): its pod keeps the label and
//     stays ready. Clients keep reaching it, through the Service and on
//     their keep-alive connections. It starts no new work: it holds their
//     requests and relays them to its successor once one serves (package
//     proxy, hold.go). It answers the heartbeats and DISCONNECTs of its own
//     sessions itself while no other replica serves. Afterwards they are
//     relayed too, and answered here only if the relay does not get through
//     within 1s or fails, or, for a DISCONNECT, while the query time limit
//     still has to cancel a query of the session.
//  2. The lease is released at once: release ends the election, and
//     released is closed once it is over (normally within milliseconds,
//     waited for at most releaseTimeout, and never past timeout after the
//     start, which bounds the handover). A follower that waits takes over
//     within 2.2 x ha.retryPeriod instead of after the drain or the expiry
//     of the lease.
//  3. successor waits until another replica serves: it leads, carries the
//     label and is ready, so that the Service routes to it. At most timeout
//     (ha.handoverTimeout) after the start; without a successor by then,
//     gaveUp is set and the held requests are refused (clients get errors
//     until a gateway serves).
//  4. The hold ends: idle keep-alive connections close, active ones after
//     their answer (their clients reconnect through the Service, to the
//     successor), and the label goes (within unlabelTimeout,
//     config.LabelRemovalTimeout; if that fails, the readiness probe takes
//     the pod out of the Service instead).
//  5. Until kube-proxy has caught up with the removal of the label, it still
//     sends some new connections here. The Quack listener stays open until
//     delay (ha.deregistrationDelay) after the removal, so that their
//     requests are relayed (without a successor: answered with an error)
//     instead of hanging in connect once the pod is gone.
//
// So the handover takes at most timeout + unlabelTimeout + delay
// (config.ShutdownBudget). Then the caller closes the listener and drains
// (see drain). A replica that never served (a follower) had no label and no
// clients: it only ends its candidacy and closes the listener at once.
//
// Only an orderly shutdown of a leader that serves holds on (holdOn, see
// readiness.holdsOn). A leader that lost its lease, or ends with another
// fatal error, still waits for its successor and keeps its listener open
// for delay, so that the requests that reach it are held and relayed (by
// the proxy, not by its readiness), but it does not report ready again and
// its label goes at once.
type handover struct {
	keepAlives     func(enabled bool)
	unlabel        func(context.Context) error
	unlabelTimeout time.Duration
	release        func()
	released       <-chan struct{}
	releaseTimeout time.Duration
	served         func() bool
	// holdOn tells whether the leader holds on to its label and readiness
	// (step 1); the caller sets hold before serving ends.
	holdOn bool
	// hold is set while the leader holds on (readiness, the labeler and the
	// proxy read it); gaveUp once no successor served in time
	// (proxy.Options.MayHold).
	hold, gaveUp *atomic.Bool
	// successor returns once another replica serves (its address), or with
	// an error when ctx ends first (ha.PeerFinder.WaitForLeader).
	successor func(ctx context.Context) (string, error)
	timeout   time.Duration
	delay     time.Duration
	log       *slog.Logger
}

// run hands over. The wait for the successor and the delay end early when
// ctx ends. The drain deadline (server.drainTimeout) starts only after it,
// when the caller closes the listener.
func (h handover) run(ctx context.Context) {
	start := time.Now()
	served := h.served()
	if served && h.holdOn {
		h.hold.Store(true) // the caller sets it before it stops serving; this is for safety
	}
	h.release()
	// The release counts towards timeout: client-go ends it in the
	// background, and after timeout the wait for the successor is over
	// anyway.
	timeout := time.NewTimer(min(h.releaseTimeout, h.timeout))
	select {
	case <-h.released:
	case <-timeout.C:
		h.log.Warn("leader election did not stop in time; the lease may expire instead of being released")
	}
	timeout.Stop()
	if served {
		sctx, cancel := context.WithDeadline(ctx, start.Add(h.timeout))
		peer, err := h.successor(sctx)
		cancel()
		if err != nil {
			h.gaveUp.Store(true)
			h.log.Warn("no other gateway serves within ha.handoverTimeout: the requests that wait for it are refused, "+
				"and clients get errors until a gateway serves", "handoverTimeout", h.timeout.String(), "err", err)
		} else {
			h.log.Info("handing over: the successor serves", "successor", peer,
				"after", time.Since(start).Round(time.Millisecond).String())
		}
	}
	h.keepAlives(false)
	h.hold.Store(false)
	uctx, cancel := context.WithTimeout(context.Background(), h.unlabelTimeout)
	if err := h.unlabel(uctx); err != nil {
		h.log.Warn("could not remove the leader label; the readiness probe takes the pod out of the Service instead", "err", err)
	}
	cancel()
	unlabelled := time.Now()
	if served {
		wait := time.NewTimer(time.Until(unlabelled.Add(h.delay)))
		select {
		case <-wait.C:
		case <-ctx.Done():
		}
		wait.Stop()
	}
	h.log.Info("closing the Quack listener", "sinceLabelRemoval", time.Since(unlabelled).Round(time.Millisecond).String(),
		"sinceShutdown", time.Since(start).Round(time.Millisecond).String())
}
