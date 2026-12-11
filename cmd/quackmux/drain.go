package main

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// drain closes the listeners at shutdown and lets the requests in flight
// finish, at most timeout (server.drainTimeout) after the Quack listener
// closed. The deadline counts from that close, not from the signal: a
// handover before it (with HA) takes no time from the drain.
//
// Shortly before the deadline (abortAfter), the queries that still wait for
// their engine are answered with an error and cancelled on the engine: a
// request that ends unanswered when the process exits can be sent again by
// libcurl (on a reused connection that got no byte of an answer), and the
// query would run twice. Fetches and uploads in flight are cut off at the
// deadline; repeating them is safe.
type drain struct {
	timeout time.Duration
	// abortQueries answers the queries that wait for their engine
	// (proxy.Gateway.AbortQueries).
	abortQueries func()
	// shutdown closes a listener and waits for its requests until the
	// context ends (http.Server.Shutdown): the Quack listener first, then
	// the admin listener, which keeps answering the probes meanwhile. All
	// share the deadline.
	shutdown []func(context.Context) error
	log      *slog.Logger
}

// abortAfter is when, counted from the close of the Quack listener, the
// queries that still wait for their engine are answered: a quarter of the
// drain before its end, at most 5s before it.
func abortAfter(timeout time.Duration) time.Duration {
	return timeout - min(timeout/4, 5*time.Second)
}

// run drains. It returns when the requests are done or at the deadline.
func (d drain) run() {
	d.log.Info("draining the requests in flight", "drainTimeout", d.timeout.String())
	// The first shutdown closes the Quack listener at once: both clocks
	// start here.
	ctx, cancel := context.WithTimeout(context.Background(), d.timeout)
	defer cancel()
	abort := time.AfterFunc(abortAfter(d.timeout), d.abortQueries)
	defer abort.Stop()
	for i, shutdown := range d.shutdown {
		if err := shutdown(ctx); i == 0 && errors.Is(err, context.DeadlineExceeded) {
			d.log.Warn("server.drainTimeout passed: requests that still run are cut off", "drainTimeout", d.timeout.String())
		}
	}
}
