package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAbortAfter(t *testing.T) {
	for timeout, want := range map[time.Duration]time.Duration{
		30 * time.Second:       25 * time.Second, // the default without HA
		9 * time.Minute:        9*time.Minute - 5*time.Second,
		20 * time.Second:       15 * time.Second,
		8 * time.Second:        6 * time.Second, // a quarter
		800 * time.Millisecond: 600 * time.Millisecond,
		0:                      0,
	} {
		if got := abortAfter(timeout); got != want {
			t.Errorf("abortAfter(%s) = %s, want %s", timeout, got, want)
		}
	}
}

// closeRecorder is a listener that records when it is closed.
type closeRecorder struct {
	net.Listener
	once   sync.Once
	closed chan struct{}
	at     time.Time // set before closed is closed
}

func (l *closeRecorder) Close() error {
	l.once.Do(func() { l.at = time.Now(); close(l.closed) })
	return l.Listener.Close()
}

// startServer serves mux on a loopback listener that records its close.
func startServer(t *testing.T, mux http.Handler) (*http.Server, *closeRecorder) {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &closeRecorder{Listener: inner, closed: make(chan struct{})}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(l) }()
	return srv, l
}

// get sends a GET and returns the body, or the error.
func get(client *http.Client, url string) string {
	resp, err := client.Get(url)
	if err != nil {
		return "error: " + err.Error()
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "error: " + err.Error()
	}
	return string(b)
}

// The drain deadline and the abort of waiting queries count from the close
// of the Quack listener, not from the signal: a handover before the close
// (with HA) takes no time from the drain, and a query is never aborted
// while the listener still accepts. A request in flight gets its answer
// after the close; one that outlasts the drain is cut off at its deadline,
// which the admin listener shares.
func TestDrainCountsFromTheListenerClose(t *testing.T) {
	const (
		timeout  = 800 * time.Millisecond
		handover = 2 * timeout // longer than the drain itself
		// The clocks start in run, just before the listener closes, and
		// timers never fire early: the lower bounds, counted from the start
		// of run, are exact. The upper ones, counted from the close, leave
		// room for a loaded machine and the race detector.
		slack = time.Second
	)
	entered := make(chan string, 2)
	aborted := make(chan struct{})
	release := make(chan struct{})
	mux := http.NewServeMux()
	// A query that waits for its engine until AbortQueries answers it.
	mux.HandleFunc("/query", func(w http.ResponseWriter, _ *http.Request) {
		entered <- "query"
		<-aborted
		_, _ = io.WriteString(w, "aborted")
	})
	// A request that outlasts the drain, like a long FETCH.
	mux.HandleFunc("/fetch", func(_ http.ResponseWriter, _ *http.Request) {
		entered <- "fetch"
		<-release
	})
	srv, l := startServer(t, mux)
	client := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(func() {
		close(release)
		_ = srv.Close()
		client.CloseIdleConnections()
	})
	url := "http://" + l.Addr().String()
	query := make(chan string, 1)
	go func() { query <- get(client, url+"/query") }()
	go func() { _ = get(client, url+"/fetch") }()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the requests did not reach the server")
		}
	}

	abortedAt := make(chan time.Time, 1)
	var logs bytes.Buffer
	var mu sync.Mutex
	var adminDeadline time.Time
	d := drain{
		timeout:      timeout,
		abortQueries: func() { abortedAt <- time.Now(); close(aborted) },
		shutdown: []func(context.Context) error{srv.Shutdown, func(ctx context.Context) error {
			adminDeadline, _ = ctx.Deadline()
			return nil
		}},
		log: slog.New(slog.NewTextHandler(&lockedWriter{mu: &mu, w: &logs}, nil)),
	}

	signal := time.Now()
	time.Sleep(handover) // the handover; the listener still accepts
	select {
	case <-aborted:
		t.Fatal("queries were aborted before the listener closed")
	default:
	}
	started := time.Now()
	d.run()
	returned := time.Now()

	select {
	case <-l.closed:
	default:
		t.Fatal("the drain did not close the listener")
	}
	closed := l.at
	if closed.Before(started) || closed.Sub(signal) < handover {
		t.Fatalf("the listener closed %s after the signal, during the handover", closed.Sub(signal))
	}
	var abort time.Time
	select {
	case abort = <-abortedAt:
	default:
		t.Fatal("the waiting query was not aborted")
	}
	want := abortAfter(timeout)
	if got := abort.Sub(started); got < want {
		t.Errorf("queries aborted %s after the drain started, want %s", got, want)
	}
	if got := abort.Sub(closed); got > want+slack {
		t.Errorf("queries aborted %s after the listener closed, want %s", got, want)
	}
	if got := returned.Sub(started); got < timeout {
		t.Errorf("the drain ended %s after it started, want the deadline %s (a request still ran)", got, timeout)
	}
	if got := returned.Sub(closed); got > timeout+slack {
		t.Errorf("the drain ended %s after the listener closed, want the deadline %s", got, timeout)
	}
	// The admin listener shares the deadline: timeout from the close.
	if adminDeadline.Before(started.Add(timeout)) || adminDeadline.After(closed.Add(timeout)) {
		t.Errorf("the admin listener's deadline is %s after the close of the Quack listener, want %s",
			adminDeadline.Sub(closed), timeout)
	}
	select {
	case got := <-query:
		if got != "aborted" {
			t.Errorf("the waiting query got %q, want the answer of the abort", got)
		}
	case <-time.After(10 * time.Second):
		t.Error("the waiting query got no answer")
	}
	if c, err := net.DialTimeout("tcp", l.Addr().String(), time.Second); err == nil {
		_ = c.Close()
		t.Error("the listener still accepts connections after the drain")
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logs.String(), "server.drainTimeout passed") {
		t.Errorf("no log line for the cut-off requests:\n%s", logs.String())
	}
}

// Once the last request is done the drain ends, before any abort.
func TestDrainEndsWhenTheRequestsAreDone(t *testing.T) {
	const timeout = 10 * time.Second
	entered := make(chan struct{})
	finish := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/fetch", func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-finish
		_, _ = io.WriteString(w, "rows")
	})
	srv, l := startServer(t, mux)
	client := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(func() {
		_ = srv.Close()
		client.CloseIdleConnections()
	})
	fetch := make(chan string, 1)
	go func() { fetch <- get(client, "http://"+l.Addr().String()+"/fetch") }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the request did not reach the server")
	}
	// The request ends 100ms after the listener closed.
	go func() {
		<-l.closed
		time.Sleep(100 * time.Millisecond)
		close(finish)
	}()

	called := false
	var mu sync.Mutex
	start := time.Now()
	drain{
		timeout: timeout,
		abortQueries: func() {
			mu.Lock()
			called = true
			mu.Unlock()
		},
		shutdown: []func(context.Context) error{srv.Shutdown},
		log:      slog.New(slog.DiscardHandler),
	}.run()
	if d := time.Since(start); d > abortAfter(timeout)/2 {
		t.Errorf("the drain took %s after the last request was done", d)
	}
	if got := <-fetch; got != "rows" {
		t.Errorf("the request in flight got %q, want its answer", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if called {
		t.Error("queries were aborted although no request was left")
	}
}
