package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// handoverRun records what a handover does, and when.
type handoverRun struct {
	mu     sync.Mutex
	events []string
	at     map[string]time.Time
	logs   bytes.Buffer
}

func (r *handoverRun) record(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
	r.at[event] = time.Now()
}

func (r *handoverRun) order() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.events, " ")
}

// newHandover returns a handover with fakes: unlabel takes unlabelFor and
// fails with unlabelErr, the election ends releaseAfter after release (never
// if negative), and a successor serves successorAfter after the handover
// asks for one (never if negative).
func newHandover(r *handoverRun, served bool, delay, unlabelFor time.Duration, unlabelErr error, releaseAfter time.Duration) handover {
	return newHandoverWith(r, served, delay, unlabelFor, unlabelErr, releaseAfter, 0)
}

func newHandoverWith(r *handoverRun, served bool, delay, unlabelFor time.Duration, unlabelErr error, releaseAfter, successorAfter time.Duration) handover {
	released := make(chan struct{})
	var hold, gaveUp atomic.Bool
	return handover{
		keepAlives: func(on bool) { r.record(fmt.Sprintf("keepalives=%v hold=%v", on, hold.Load())) },
		unlabel: func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				r.record("unlabel without deadline")
			}
			if hold.Load() {
				r.record("unlabel while held")
			}
			select {
			case <-time.After(unlabelFor):
			case <-ctx.Done():
				r.record("unlabel gave up")
				return ctx.Err()
			}
			r.record("unlabelled")
			return unlabelErr
		},
		unlabelTimeout: time.Second,
		release: func() {
			r.record(fmt.Sprintf("release hold=%v", hold.Load()))
			if releaseAfter >= 0 {
				time.AfterFunc(releaseAfter, func() { r.record("released"); close(released) })
			}
		},
		released:       released,
		releaseTimeout: 300 * time.Millisecond,
		served:         func() bool { return served },
		holdOn:         served,
		hold:           &hold,
		gaveUp:         &gaveUp,
		successor: func(ctx context.Context) (string, error) {
			r.record(fmt.Sprintf("successor? hold=%v", hold.Load()))
			if successorAfter < 0 {
				<-ctx.Done()
				r.record("no successor")
				return "", fmt.Errorf("no gateway serves: %w", context.Cause(ctx))
			}
			select {
			case <-time.After(successorAfter):
			case <-ctx.Done():
				r.record("no successor")
				return "", ctx.Err()
			}
			r.record("successor serves")
			return "10.0.0.2:9494", nil
		},
		timeout: 2 * time.Second,
		delay:   delay,
		log:     slog.New(slog.NewTextHandler(&lockedWriter{mu: &r.mu, w: &r.logs}, nil)),
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// A leader that served hands over make-before-break: it releases the lease
// while it holds on to its label and readiness, waits for its successor,
// then ends the hold, removes the label and keeps the Quack listener open
// until ha.deregistrationDelay after the removal.
func TestHandoverOrderAndDelay(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandoverWith(r, true, 400*time.Millisecond, 50*time.Millisecond, nil, 20*time.Millisecond, 100*time.Millisecond)
	h.run(context.Background())
	r.record("closing")
	want := "release hold=true released successor? hold=true successor serves keepalives=false hold=true unlabelled closing"
	if got := r.order(); got != want {
		t.Fatalf("order %q, want %q", got, want)
	}
	if h.hold.Load() || h.gaveUp.Load() {
		t.Fatalf("after the handover: hold %v, gaveUp %v", h.hold.Load(), h.gaveUp.Load())
	}
	if d := r.at["closing"].Sub(r.at["unlabelled"]); d < h.delay {
		t.Fatalf("the listener closes %s after the label removal, want at least the delay %s", d, h.delay)
	} else if d > h.delay+200*time.Millisecond {
		t.Fatalf("the listener closes %s after the label removal, want about the delay %s", d, h.delay)
	}
	for _, line := range []string{"handing over: the successor serves", "successor=10.0.0.2:9494", "closing the Quack listener"} {
		if !strings.Contains(r.logs.String(), line) {
			t.Errorf("no %q in the log:\n%s", line, r.logs.String())
		}
	}
}

// Without a successor, the hold ends ha.handoverTimeout after the start (the
// release counts), gaveUp tells the proxy to refuse the held requests, and
// the label goes as before.
func TestHandoverWithoutSuccessor(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandoverWith(r, true, 0, 0, nil, 100*time.Millisecond, -1)
	h.timeout = 300 * time.Millisecond
	start := time.Now()
	h.run(context.Background())
	if d := r.at["no successor"].Sub(start); d < h.timeout || d > h.timeout+150*time.Millisecond {
		t.Fatalf("gave up on the successor %s after the start, want about %s", d, h.timeout)
	}
	if !h.gaveUp.Load() || h.hold.Load() {
		t.Fatalf("gaveUp %v, hold %v", h.gaveUp.Load(), h.hold.Load())
	}
	if got := r.order(); !strings.HasSuffix(got, "no successor keepalives=false hold=true unlabelled") {
		t.Fatalf("order %q", got)
	}
	if !strings.Contains(r.logs.String(), "no other gateway serves within ha.handoverTimeout") {
		t.Errorf("not logged:\n%s", r.logs.String())
	}
}

// The delay counts from the label removal: a slow release does not add to it.
func TestHandoverDelayIncludesTheRelease(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandover(r, true, 300*time.Millisecond, 0, nil, 200*time.Millisecond)
	h.run(context.Background())
	r.record("closing")
	if d := r.at["closing"].Sub(r.at["unlabelled"]); d < h.delay || d > h.delay+150*time.Millisecond {
		t.Fatalf("closes %s after the label removal, want about %s", d, h.delay)
	}
}

// A leader that lost its lease (or ends with another fatal error) does not
// hold on: its readiness stays false and its label goes at once. It still
// waits for its successor and keeps the listener open for the delay, so
// that the proxy relays the requests that reach it.
func TestHandoverAfterLostLease(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandoverWith(r, true, 200*time.Millisecond, 0, nil, 20*time.Millisecond, 100*time.Millisecond)
	h.holdOn = false
	h.run(context.Background())
	r.record("closing")
	want := "release hold=false released successor? hold=false successor serves keepalives=false hold=false unlabelled closing"
	if got := r.order(); got != want {
		t.Fatalf("order %q, want %q", got, want)
	}
	if h.hold.Load() || h.gaveUp.Load() {
		t.Fatalf("after the handover: hold %v, gaveUp %v", h.hold.Load(), h.gaveUp.Load())
	}
	if d := r.at["closing"].Sub(r.at["unlabelled"]); d < h.delay {
		t.Fatalf("the listener closes %s after the label removal, want at least the delay %s", d, h.delay)
	}
}

// The wait for the release counts towards ha.handoverTimeout: with a
// release timeout longer than the handover timeout (ha.renewDeadline + 1s
// above ha.handoverTimeout) and an election that does not end, the
// handover still gives up at ha.handoverTimeout, so that the shutdown stays
// within its budget (config.ShutdownBudget).
func TestHandoverReleaseWaitIsBoundedByTheTimeout(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandoverWith(r, true, 0, 0, nil, -1, -1)
	h.releaseTimeout = time.Hour
	h.timeout = 200 * time.Millisecond
	start := time.Now()
	h.run(context.Background())
	if d := time.Since(start); d < h.timeout || d > h.timeout+200*time.Millisecond {
		t.Fatalf("the handover took %s, want about ha.handoverTimeout %s", d, h.timeout)
	}
	if !h.gaveUp.Load() {
		t.Fatal("no successor within ha.handoverTimeout, but gaveUp is not set")
	}
	if !strings.Contains(r.logs.String(), "did not stop in time") {
		t.Errorf("not logged:\n%s", r.logs.String())
	}
}

// A follower was no endpoint of the Service: it neither holds nor waits for
// a successor, and closes at once.
func TestHandoverFollowerDoesNotWait(t *testing.T) {
	r := &handoverRun{at: map[string]time.Time{}}
	h := newHandoverWith(r, false, time.Hour, 0, nil, 0, -1)
	start := time.Now()
	h.run(context.Background())
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("a follower waited %s", d)
	}
	if got, want := r.order(), "release hold=false released keepalives=false hold=false unlabelled"; got != want {
		t.Fatalf("order %q, want %q", got, want)
	}
}

// Neither a failed label removal nor an election that does not end stops
// the handover; the context ends the wait for a successor and the delay.
func TestHandoverFailures(t *testing.T) {
	t.Run("label removal fails", func(t *testing.T) {
		r := &handoverRun{at: map[string]time.Time{}}
		h := newHandover(r, true, 100*time.Millisecond, 0, errors.New("injected: patch refused"), 0)
		h.run(context.Background())
		if !strings.Contains(r.logs.String(), "injected: patch refused") {
			t.Errorf("the failure is not logged:\n%s", r.logs.String())
		}
	})
	t.Run("label removal hangs", func(t *testing.T) {
		r := &handoverRun{at: map[string]time.Time{}}
		h := newHandover(r, true, 0, time.Hour, nil, 0)
		h.unlabelTimeout = 50 * time.Millisecond
		start := time.Now()
		h.run(context.Background())
		if d := time.Since(start); d > time.Second {
			t.Fatalf("took %s", d)
		}
		if got := r.order(); !strings.Contains(got, "unlabel gave up") || strings.Contains(got, "without deadline") {
			t.Fatalf("order %q", got)
		}
	})
	t.Run("election does not end", func(t *testing.T) {
		r := &handoverRun{at: map[string]time.Time{}}
		h := newHandover(r, true, 0, 0, nil, -1)
		start := time.Now()
		h.run(context.Background())
		if d := time.Since(start); d < h.releaseTimeout || d > h.releaseTimeout+200*time.Millisecond {
			t.Fatalf("took %s, want about the release timeout %s", d, h.releaseTimeout)
		}
		if !strings.Contains(r.logs.String(), "did not stop in time") {
			t.Errorf("not logged:\n%s", r.logs.String())
		}
	})
	t.Run("context ends", func(t *testing.T) {
		r := &handoverRun{at: map[string]time.Time{}}
		h := newHandoverWith(r, true, time.Hour, 0, nil, 0, -1)
		h.timeout = time.Hour
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		h.run(ctx)
		if d := time.Since(start); d > time.Second {
			t.Fatalf("the handover outlasted its context: %s", d)
		}
	})
}
