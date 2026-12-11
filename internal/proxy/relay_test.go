package proxy

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/config"
	"quackmux/internal/metrics"
	"quackmux/internal/wire"
)

var relayTestKey = []byte("0123456789abcdef0123456789abcdef")

const relayBaseConfig = `
auth:
  mode: none
provider:
  type: kubernetes
profiles:
  default: {}
`

// syncBuffer collects log output from concurrent handlers.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// newRelayGateway returns a gateway that relays with relayTestKey; mut
// adjusts its configuration first.
func newRelayGateway(t *testing.T, mut func(*config.Config)) (*Gateway, *syncBuffer) {
	t.Helper()
	cfg, err := config.Parse([]byte(relayBaseConfig))
	if err != nil {
		t.Fatal(err)
	}
	if mut != nil {
		mut(cfg)
	}
	logs := &syncBuffer{}
	g := New(Options{Config: cfg, Log: slog.New(slog.NewTextHandler(logs, nil)), Metrics: metrics.New(),
		SessionKey: relayTestKey, Ready: func() (bool, string) { return true, "" }})
	if g.relay == nil {
		t.Fatalf("relay not set up: %v", g.relayErr)
	}
	g.relay.retryMin, g.relay.retryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(g.relay.tr.CloseIdleConnections)
	return g, logs
}

// relayFront is the relaying gateway: its handler relays every request.
type relayFront struct {
	*httptest.Server
	mu       sync.Mutex
	outcomes []string
	errs     []error
	remotes  []string
}

func newRelayFront(t *testing.T, g *Gateway, rq func(r *http.Request) RelayRequest) *relayFront {
	t.Helper()
	f := &relayFront{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.remotes = append(f.remotes, r.RemoteAddr)
		f.mu.Unlock()
		outcome, err := g.Relay(w, r, rq(r))
		if err != nil {
			if !errors.Is(err, ErrRelayNotSent) {
				t.Errorf("Relay returned %v, which does not wrap ErrRelayNotSent", err)
			}
			writeError(w, "local answer: "+err.Error(), wire.ExceptionConnection, false)
		}
		f.mu.Lock()
		f.outcomes = append(f.outcomes, outcome)
		f.errs = append(f.errs, err)
		f.mu.Unlock()
	}))
	t.Cleanup(f.Close)
	return f
}

// result waits until the handler has relayed request i (from 0) and
// returns its outcome and error: the client can have the answer before the
// handler returns.
func (f *relayFront) result(t *testing.T, i int) (string, error) {
	t.Helper()
	var out string
	var err error
	relayEventually(t, "the relay to end", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.outcomes) <= i {
			return false
		}
		out, err = f.outcomes[i], f.errs[i]
		return true
	})
	return out, err
}

// remote returns the client address of request i as the handler saw it.
func (f *relayFront) remote(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.remotes[i]
}

// relayPeer is the gateway that serves.
type relayPeer struct {
	*httptest.Server
	calls  atomic.Int32
	mu     sync.Mutex
	heads  []http.Header
	bodies [][]byte // what the handler read (nil: it did not read)
}

func newRelayPeer(t *testing.T, handle func(call int, w http.ResponseWriter, r *http.Request) []byte) *relayPeer {
	t.Helper()
	p := &relayPeer{}
	p.Server = httptest.NewUnstartedServer(p.handler(handle))
	p.Start()
	t.Cleanup(p.Close)
	return p
}

func (p *relayPeer) handler(handle func(call int, w http.ResponseWriter, r *http.Request) []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(p.calls.Add(1))
		p.mu.Lock()
		p.heads = append(p.heads, r.Header.Clone())
		p.mu.Unlock()
		body := handle(n, w, r)
		p.mu.Lock()
		p.bodies = append(p.bodies, body)
		p.mu.Unlock()
	})
}

func (p *relayPeer) addr() string { return p.Listener.Addr().String() }

// body waits until the handler of request i (from 0) returned, and returns
// what it read.
func (p *relayPeer) body(t *testing.T, i int) []byte {
	t.Helper()
	var b []byte
	relayEventually(t, "the peer's handler to end", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.bodies) <= i {
			return false
		}
		b = p.bodies[i]
		return true
	})
	return b
}

func (p *relayPeer) header(i int) http.Header {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.heads[i]
}

func readBody(t *testing.T, r *http.Request) []byte {
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("peer: reading the body: %v", err)
	}
	return b
}

var (
	successAnswer = wire.EncodeEmpty(wire.Header{Type: wire.TypeSuccessResponse})
	notReadyMsg   = wire.ErrorResponse{Message: notReadyPrefix + ": starting up", ExceptionType: wire.ExceptionConnection}.Encode()
)

// writeNotReadyMsg answers like a gateway that does not serve
// (refuseNotReady): notReadyMsg, marked with NotReadyHeader.
func writeNotReadyMsg(w http.ResponseWriter) {
	w.Header().Set(NotReadyHeader, "1")
	writeBody(w, notReadyMsg)
}

func prepareMsg(sql string) []byte {
	return wire.PrepareRequest{SQL: sql, QueryUUID: wire.Hugeint{Upper: 7, Lower: 9}}.Encode(wire.Header{ConnectionID: "qmTestConnection"})
}

func uploadMsg(n int) []byte {
	msg := wire.Header{Type: wire.TypeSendDataRequest, ConnectionID: "qmTestConnection"}.Encode()
	for i := range n {
		msg = append(msg, byte(i))
	}
	return msg
}

// clientPost sends msg to url; size -1 sends it chunked.
func clientPost(t *testing.T, ctx context.Context, url string, msg []byte, size int64, hdr http.Header) (*http.Response, []byte, error) {
	t.Helper()
	var body io.Reader = bytes.NewReader(msg)
	if size < 0 {
		body = io.MultiReader(bytes.NewReader(msg)) // no known length
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/quack", body)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = size
	for k, vs := range hdr {
		req.Header[k] = vs
	}
	c := &http.Client{Transport: &http.Transport{}}
	defer c.CloseIdleConnections()
	resp, err := c.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp, b, err
}

// mustPost is clientPost of a complete message that must get HTTP 200.
func mustPost(t *testing.T, url string, msg []byte, size int64, hdr http.Header) []byte {
	t.Helper()
	resp, b, err := clientPost(t, context.Background(), url, msg, size, hdr)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP %d, want 200", resp.StatusCode)
	}
	return b
}

func errorMessage(t *testing.T, body []byte) string {
	t.Helper()
	e, err := wire.DecodeErrorResponse(body)
	if err != nil {
		t.Fatalf("expected an ERROR_RESPONSE, got %x: %v", body[:min(len(body), 16)], err)
	}
	return e.Message
}

func relayEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitBudgetFree waits until the whole buffer budget is free again.
func waitBudgetFree(t *testing.T, g *Gateway, user string) {
	t.Helper()
	total := g.cfg.Server.Upstream.BufferBudgetBytes
	relayEventually(t, "the buffer budget to be returned", func() bool {
		if g.buffers.userBytes(user) != 0 || !g.buffers.total.TryAcquire(total) {
			return false
		}
		g.buffers.total.Release(total)
		return true
	})
}

// relayResults counts quackmux_relay_seconds by result.
func relayResults(t *testing.T, g *Gateway) map[string]uint64 {
	t.Helper()
	mfs, err := g.met.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for _, mf := range mfs {
		if mf.GetName() != "quackmux_relay_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "result" {
					out[l.GetValue()] += m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return out
}

func deadlineIn(d time.Duration) time.Time { return time.Now().Add(d) }

// The relay header carries the client address under an HMAC of a key
// derived from the session key: a peer with the key verifies it, anything
// else (another key, a timestamp outside 60s, a changed field, garbage) is
// rejected.
func TestRelayHeaderSignature(t *testing.T) {
	key, err := deriveRelayKey(relayTestKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	const addr = "203.0.113.7:51234"
	v := signRelay(key, now, "POST", "/quack", addr)

	for _, d := range []time.Duration{0, 59 * time.Second, -59 * time.Second} {
		got, err := verifyRelay(key, now.Add(d), "POST", "/quack", v)
		if err != nil || got != addr {
			t.Fatalf("verify at %v: %q, %v", d, got, err)
		}
	}
	for _, a := range []string{"[2001:db8::1]:443", "[fe80::1%eth0]:9494", "10.0.0.1:1"} {
		if got, err := verifyRelay(key, now, "POST", "/quack", signRelay(key, now, "POST", "/quack", a)); err != nil || got != a {
			t.Fatalf("address %q: got %q, %v", a, got, err)
		}
	}

	other, err := deriveRelayKey([]byte("another session key, 16+ bytes"))
	if err != nil {
		t.Fatal(err)
	}
	// The session key is never used raw: a header signed with it fails.
	rawSigned := signRelay(relayTestKey, now, "POST", "/quack", addr)
	sealerKey := sha256.Sum256(append([]byte("quackmux/session-id/v1\x00"), relayTestKey...))
	if bytes.Equal(key, relayTestKey) || bytes.Equal(key, sealerKey[:]) {
		t.Fatal("the relay key is the session key or the sealer's key")
	}
	tsField := "ts=" + strconv.FormatInt(now.Unix(), 10)
	for name, tc := range map[string]struct {
		key          []byte
		at           time.Time
		method, path string
		value        string
		wantErr      error
	}{
		"wrong key":          {other, now, "POST", "/quack", v, errRelayMAC},
		"raw session key":    {key, now, "POST", "/quack", rawSigned, errRelayMAC},
		"too old":            {key, now.Add(61 * time.Second), "POST", "/quack", v, errRelayStale},
		"from the future":    {key, now.Add(-61 * time.Second), "POST", "/quack", v, errRelayStale},
		"tampered address":   {key, now, "POST", "/quack", strings.Replace(v, url.QueryEscape(addr), url.QueryEscape("198.51.100.1:51234"), 1), errRelayMAC},
		"tampered timestamp": {key, now, "POST", "/quack", strings.Replace(v, tsField, "ts="+strconv.FormatInt(now.Unix()+1, 10), 1), errRelayMAC},
		"other method":       {key, now, "GET", "/quack", v, errRelayMAC},
		"other path":         {key, now, "POST", "/", v, errRelayMAC},
		"other version":      {key, now, "POST", "/quack", "v2" + strings.TrimPrefix(v, "v1"), errRelayHeader},
		"missing mac":        {key, now, "POST", "/quack", v[:strings.LastIndex(v, ";")], errRelayHeader},
		"empty address":      {key, now, "POST", "/quack", signRelay(key, now, "POST", "/quack", ""), errRelayHeader},
		"garbage":            {key, now, "POST", "/quack", "trust me", errRelayHeader},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := verifyRelay(tc.key, tc.at, tc.method, tc.path, tc.value)
			if !errors.Is(err, tc.wantErr) || got != "" {
				t.Fatalf("got %q, %v; want %v", got, err, tc.wantErr)
			}
		})
	}
	if _, err := deriveRelayKey([]byte("short")); err == nil {
		t.Fatal("a session key under 16 bytes was accepted")
	}
}

// The gateway takes the client address of a request from a valid relay
// header, and ignores (with one warning) every invalid one. Only valid ones
// change RemoteAddr; every header blocks relaying (IsRelayed).
func TestAttributeRelayed(t *testing.T) {
	g, logs := newRelayGateway(t, nil)
	now := time.Unix(1_800_000_000, 0)
	g.SetClock(func() time.Time { return now })
	key, _ := deriveRelayKey(relayTestKey)
	other, _ := deriveRelayKey([]byte("another session key, 16+ bytes"))
	req := func(vals ...string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/quack", nil)
		r.RemoteAddr = "10.1.2.3:4444" // the relaying peer
		for _, v := range vals {
			r.Header.Add(RelayHeader, v)
		}
		return r
	}

	plain := req()
	if got := g.attributeRelayed(plain); got != plain || IsRelayed(plain) {
		t.Fatal("a request without relay header was changed or counts as relayed")
	}
	valid := req(signRelay(key, now, "POST", "/quack", "203.0.113.7:51234"))
	got := g.attributeRelayed(valid)
	if got.RemoteAddr != "203.0.113.7:51234" || valid.RemoteAddr != "10.1.2.3:4444" || !IsRelayed(got) {
		t.Fatalf("valid header: RemoteAddr %q (original %q)", got.RemoteAddr, valid.RemoteAddr)
	}
	for name, r := range map[string]*http.Request{
		"wrong key": req(signRelay(other, now, "POST", "/quack", "203.0.113.7:51234")),
		"stale":     req(signRelay(key, now.Add(-2*time.Minute), "POST", "/quack", "203.0.113.7:51234")),
		"forged":    req("v1;ts=1800000000;addr=203.0.113.7%3A51234;mac=AAAA"),
		"twice": req(signRelay(key, now, "POST", "/quack", "203.0.113.7:51234"),
			signRelay(key, now, "POST", "/quack", "198.51.100.1:1")),
	} {
		if got := g.attributeRelayed(r); got.RemoteAddr != "10.1.2.3:4444" || !IsRelayed(r) {
			t.Errorf("%s: RemoteAddr %q, relayed %v", name, got.RemoteAddr, IsRelayed(r))
		}
	}
	if n := strings.Count(logs.String(), "ignoring an invalid"); n != 1 {
		t.Errorf("%d warnings about invalid relay headers, want 1 (rate-limited):\n%s", n, logs)
	}

	// Without a session key no header is trusted.
	cfg, _ := config.Parse([]byte(relayBaseConfig))
	nokey := New(Options{Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	nokey.SetClock(func() time.Time { return now })
	if got := nokey.attributeRelayed(req(signRelay(key, now, "POST", "/quack", "203.0.113.7:51234"))); got.RemoteAddr != "10.1.2.3:4444" {
		t.Fatalf("a gateway without session key trusted a relay header: %q", got.RemoteAddr)
	}
}

// During a rotation of the session key (server.previousSessionKeyFiles),
// replicas sign relay headers with different keys: a header signed under a
// previous key is accepted, one under a key this replica does not hold is
// not, and a stale header stays stale under any key.
func TestAttributeRelayedDuringKeyRotation(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	oldKey := []byte("the old session key, 32 bytes...")
	newKey := []byte("the new session key, 32 bytes...")
	cfg, err := config.Parse([]byte(relayBaseConfig))
	if err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	g := New(Options{Config: cfg, Log: slog.New(slog.NewTextHandler(logs, nil)),
		SessionKey: newKey, PreviousSessionKeys: [][]byte{[]byte("short"), oldKey}})
	g.SetClock(func() time.Time { return now })
	if len(g.relayPreviousKeys) != 1 || !strings.Contains(logs.String(), "a previous session key cannot authenticate relay headers") {
		t.Fatalf("previous keys %d, want 1 (the short key is skipped with a warning):\n%s", len(g.relayPreviousKeys), logs)
	}
	derive := func(k []byte) []byte {
		d, err := deriveRelayKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	req := func(v string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/quack", nil)
		r.RemoteAddr = "10.1.2.3:4444"
		r.Header.Set(RelayHeader, v)
		return r
	}
	for name, tc := range map[string]struct {
		header string
		want   string
	}{
		"current key":  {signRelay(derive(newKey), now, "POST", "/quack", "203.0.113.7:1"), "203.0.113.7:1"},
		"previous key": {signRelay(derive(oldKey), now, "POST", "/quack", "203.0.113.8:2"), "203.0.113.8:2"},
		"unknown key":  {signRelay(derive([]byte("a key nobody here holds, 32 bytes")), now, "POST", "/quack", "203.0.113.9:3"), "10.1.2.3:4444"},
		"stale under the previous key": {signRelay(derive(oldKey), now.Add(-2*time.Minute), "POST", "/quack", "203.0.113.9:4"),
			"10.1.2.3:4444"},
	} {
		if got := g.attributeRelayed(req(tc.header)).RemoteAddr; got != tc.want {
			t.Errorf("%s: RemoteAddr %q, want %q", name, got, tc.want)
		}
	}
	if _, err := g.verifyRelay("POST", "/quack", signRelay(derive(oldKey), now.Add(-2*time.Minute), "POST", "/quack", "203.0.113.9:4")); !errors.Is(err, errRelayStale) {
		t.Errorf("stale header under the previous key: %v, want %v", err, errRelayStale)
	}
}

// The relay sends the request byte for byte with the routing headers, the
// Origin, the content type and length, and a relay header that names the
// client; the peer's answer (status, headers, body) reaches the client.
func TestRelayCopiesRequestAndAnswer(t *testing.T) {
	g, _ := newRelayGateway(t, nil)
	answer := wire.PrepareRequest{SQL: "an answer"}.Encode(wire.Header{Type: wire.TypePrepareResponse})
	peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		b := readBody(t, r)
		w.Header().Set("X-Peer", "yes")
		w.Header().Set("Content-Type", wire.ContentType)
		_, _ = w.Write(answer)
		return b
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice"}
	})

	msg := prepareMsg("SELECT 42")
	hdr := http.Header{
		"X-Quackmux-Share-Level": {"USER"},
		"X-Quackmux-Profile":     {"small"},
		"X-Quackmux-Memory":      {"4Gi"},
		"Origin":                 {"https://app.example"},
		"Content-Type":           {"application/octet-stream"},
		"Authorization":          {"Bearer not-for-the-peer"},
		"Cookie":                 {"not=for-the-peer"},
	}
	resp, body, err := clientPost(t, context.Background(), front.URL, msg, int64(len(msg)), hdr)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !bytes.Equal(body, answer) || resp.Header.Get("X-Peer") != "yes" ||
		resp.Header.Get("Content-Type") != wire.ContentType || resp.ContentLength != int64(len(answer)) {
		t.Fatalf("client got HTTP %d, %d bytes (want %d), headers %v", resp.StatusCode, len(body), len(answer), resp.Header)
	}
	if out, err := front.result(t, 0); out != metrics.OutcomeRelayed || err != nil {
		t.Fatalf("outcome %q, %v", out, err)
	}
	if !bytes.Equal(peer.body(t, 0), msg) {
		t.Fatal("the peer got another body")
	}
	ph := peer.header(0)
	for _, k := range []string{"X-Quackmux-Share-Level", "X-Quackmux-Profile", "X-Quackmux-Memory", "Origin", "Content-Type"} {
		if ph.Get(k) != hdr.Get(k) {
			t.Errorf("header %s: peer got %q, want %q", k, ph.Get(k), hdr.Get(k))
		}
	}
	for _, k := range []string{"Authorization", "Cookie"} {
		if ph.Get(k) != "" {
			t.Errorf("header %s reached the peer", k)
		}
	}
	if ph.Get("Content-Length") != strconv.Itoa(len(msg)) {
		t.Errorf("Content-Length %q, want %d", ph.Get("Content-Length"), len(msg))
	}
	key, _ := deriveRelayKey(relayTestKey)
	addr, err := verifyRelay(key, time.Now(), http.MethodPost, "/quack", ph.Get(RelayHeader))
	if err != nil || addr != front.remote(0) {
		t.Fatalf("relay header names %q (%v), want the client %q", addr, err, front.remote(0))
	}
	waitBudgetFree(t, g, "alice")
	if n := relayResults(t, g)[metrics.OutcomeRelayed]; n != 1 {
		t.Fatalf("quackmux_relay_seconds{result=relayed} counted %d, want 1", n)
	}
}

// A buffered body is sent again after the peer answered "not ready" (it did
// not run), until the peer serves.
func TestRelayRetriesBufferedBodyAfterNotReady(t *testing.T) {
	for _, readFirst := range []bool{false, true} {
		t.Run("peer reads the body first: "+strconv.FormatBool(readFirst), func(t *testing.T) {
			g, _ := newRelayGateway(t, nil)
			peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
				if call == 1 {
					var b []byte
					if readFirst {
						b = readBody(t, r)
					}
					writeNotReadyMsg(w)
					return b
				}
				b := readBody(t, r)
				writeBody(w, successAnswer)
				return b
			})
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
			})
			msg := prepareMsg("INSERT INTO t VALUES (1)")
			if body := mustPost(t, front.URL, msg, int64(len(msg)), nil); !bytes.Equal(body, successAnswer) {
				t.Fatalf("client got %x", body)
			}
			if n := peer.calls.Load(); n != 2 {
				t.Fatalf("peer saw %d requests, want 2", n)
			}
			if !bytes.Equal(peer.body(t, 1), msg) || (readFirst && !bytes.Equal(peer.body(t, 0), msg)) {
				t.Fatal("the body was not sent whole")
			}
			if out, err := front.result(t, 0); out != metrics.OutcomeRelayed || err != nil {
				t.Fatalf("outcome %q, %v", out, err)
			}
			waitBudgetFree(t, g, "alice")
		})
	}
}

// Without time left, a "not ready" answer is no answer of the relay: the
// request did not run, and the caller answers it.
func TestRelayNotReadyWithoutDeadlineIsNotSent(t *testing.T) {
	g, _ := newRelayGateway(t, nil)
	peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		writeNotReadyMsg(w)
		return nil
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice"}
	})
	msg := prepareMsg("SELECT 1")
	if m := errorMessage(t, mustPost(t, front.URL, msg, int64(len(msg)), nil)); !strings.HasPrefix(m, "local answer: ") ||
		!strings.Contains(m, "starting up") {
		t.Fatalf("client got %q", m)
	}
	if n := peer.calls.Load(); n != 1 {
		t.Fatalf("peer saw %d requests, want 1", n)
	}
	waitBudgetFree(t, g, "alice")
	if n := relayResults(t, g)[relayNotSent]; n != 1 {
		t.Fatalf("not_sent counted %d times, want 1", n)
	}
}

// A streamed body (too large to buffer, of unknown length, or without room
// in the budget) that went out is never sent again, not even after "not
// ready": the client gets that answer.
func TestRelayStreamedBodyIsNotRetried(t *testing.T) {
	msg := uploadMsg(64 << 10)
	for name, tc := range map[string]struct {
		mut  func(*config.Config)
		size int64
	}{
		"too large":      {func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 }, int64(len(msg))},
		"unknown length": {nil, -1},
		"no budget":      {func(c *config.Config) { c.Server.Upstream.BufferBudgetBytes = 1 << 10 }, int64(len(msg))},
		"buffering off":  {func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = -1 }, int64(len(msg))},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, tc.mut)
			peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
				b := readBody(t, r) // the body went out
				writeNotReadyMsg(w)
				return b
			})
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
			})
			if m := errorMessage(t, mustPost(t, front.URL, msg, tc.size, nil)); !strings.HasPrefix(m, notReadyPrefix) {
				t.Fatalf("client got %q, want the peer's answer", m)
			}
			if n := peer.calls.Load(); n != 1 {
				t.Fatalf("peer saw %d requests, want 1", n)
			}
			if !bytes.Equal(peer.body(t, 0), msg) {
				t.Fatal("the peer got another body")
			}
			if out, err := front.result(t, 0); out != metrics.OutcomeRelayFailed || err != nil {
				t.Fatalf("outcome %q, %v", out, err)
			}
			waitBudgetFree(t, g, "alice")
		})
	}
}

// A streamed body goes out with "Expect: 100-continue": when the peer
// answers "not ready" without asking for it, it is still unread and is sent
// (once) to the next attempt.
func TestRelayRetriesStreamedBodyThePeerDidNotRead(t *testing.T) {
	g, _ := newRelayGateway(t, func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 })
	msg := uploadMsg(256 << 10)
	peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
		if call == 1 {
			writeNotReadyMsg(w) // like refuseNotReady: the body is never read
			return nil
		}
		b := readBody(t, r)
		writeBody(w, successAnswer)
		return b
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
	})
	if body := mustPost(t, front.URL, msg, int64(len(msg)), nil); !bytes.Equal(body, successAnswer) {
		t.Fatalf("client got %x", body[:min(len(body), 64)])
	}
	if n := peer.calls.Load(); n != 2 {
		t.Fatalf("peer saw %d requests, want 2", n)
	}
	if !bytes.Equal(peer.body(t, 1), msg) {
		t.Fatal("the second attempt did not get the whole body")
	}
	if peer.header(0).Get("Expect") != "100-continue" {
		t.Fatalf("Expect %q", peer.header(0).Get("Expect"))
	}
}

// hangUp reads the request and closes the connection without an answer.
func hangUp(t *testing.T, w http.ResponseWriter, r *http.Request) []byte {
	b := readBody(t, r)
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return b
	}
	conn.Close()
	return b
}

// When the connection breaks after the body went out, the client gets an
// ERROR_RESPONSE with HTTP 200 that says the request may have run, and the
// request is never sent again.
func TestRelayFailureAfterBodySent(t *testing.T) {
	for name, tc := range map[string]struct {
		msg  []byte
		size int64
		mut  func(*config.Config)
	}{
		"buffered prepare": {prepareMsg("DELETE FROM t"), -2, nil},
		"streamed upload":  {uploadMsg(64 << 10), -2, func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 }},
		"chunked upload":   {uploadMsg(64 << 10), -1, nil},
	} {
		t.Run(name, func(t *testing.T) {
			g, logs := newRelayGateway(t, tc.mut)
			peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte { return hangUp(t, w, r) })
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
			})
			size := tc.size
			if size == -2 {
				size = int64(len(tc.msg))
			}
			if m := errorMessage(t, mustPost(t, front.URL, tc.msg, size, nil)); !strings.Contains(m, "may have run") {
				t.Fatalf("client got %q", m)
			}
			if n := peer.calls.Load(); n != 1 {
				t.Fatalf("peer saw %d requests, want 1", n)
			}
			if !bytes.Equal(peer.body(t, 0), tc.msg) {
				t.Fatal("the peer did not get the whole body")
			}
			if out, err := front.result(t, 0); out != metrics.OutcomeRelayFailed || err != nil {
				t.Fatalf("outcome %q, %v", out, err)
			}
			if !strings.Contains(logs.String(), "failed after it was sent") {
				t.Errorf("no warning logged:\n%s", logs)
			}
			waitBudgetFree(t, g, "alice")
		})
	}
}

// A peer that breaks off a small answer leaves an ERROR_RESPONSE of the
// relay (nothing went to the client yet); one that breaks off a large
// answer midway, after its headers went to the client, cuts the response
// off, so that the client never takes it for a complete message.
func TestRelayBrokenAnswer(t *testing.T) {
	brokenAnswer := func(size, sent int) func(int, http.ResponseWriter, *http.Request) []byte {
		return func(_ int, w http.ResponseWriter, r *http.Request) []byte {
			b := readBody(t, r)
			w.Header().Set("Content-Type", wire.ContentType)
			w.Header().Set("Content-Length", strconv.Itoa(size))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(append(wire.EncodeEmpty(wire.Header{Type: wire.TypeFetchResponse}), make([]byte, sent)...))
			w.(http.Flusher).Flush()
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return b
		}
	}
	t.Run("small", func(t *testing.T) {
		g, _ := newRelayGateway(t, nil)
		peer := newRelayPeer(t, brokenAnswer(1000, 10))
		front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
			return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice"}
		})
		msg := prepareMsg("SELECT 1")
		if m := errorMessage(t, mustPost(t, front.URL, msg, int64(len(msg)), nil)); !strings.Contains(m, "may have run") {
			t.Fatalf("client got %q", m)
		}
		waitBudgetFree(t, g, "alice")
	})
	t.Run("large", func(t *testing.T) {
		g, _ := newRelayGateway(t, nil)
		peer := newRelayPeer(t, brokenAnswer(4<<20, 256<<10))
		front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
			return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice"}
		})
		msg := wire.FetchRequest{QueryUUID: wire.Hugeint{Upper: 1}}.Encode(wire.Header{ConnectionID: "qmTestConnection"})
		resp, body, err := clientPost(t, context.Background(), front.URL, msg, int64(len(msg)), nil)
		if err == nil {
			t.Fatalf("the client read a complete answer of %d bytes (HTTP %d)", len(body), resp.StatusCode)
		}
		if n := peer.calls.Load(); n != 1 {
			t.Fatalf("peer saw %d requests, want 1", n)
		}
		waitBudgetFree(t, g, "alice")
		relayEventually(t, "the aborted relay to count", func() bool { return relayResults(t, g)[metrics.OutcomeRelayFailed] == 1 })
	})
}

// A request that carries a relay header, valid or not, is never relayed
// again: of two gateways that each relay what they cannot serve, the second
// answers itself, and the request never reaches a third.
func TestRelayHopLimit(t *testing.T) {
	g1, _ := newRelayGateway(t, nil)
	g2, _ := newRelayGateway(t, nil)
	third := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		writeBody(w, successAnswer)
		return nil
	})
	var hopErrs atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The second gateway does not serve either: it would relay on.
		_, err := g2.Relay(w, r, RelayRequest{Peer: StaticPeer(third.addr()), Deadline: deadlineIn(time.Second)})
		if errors.Is(err, ErrRelayHopLimit) {
			hopErrs.Add(1)
		}
		if err != nil {
			writeNotReady(w, notReadyPrefix+": "+ReasonNotLeader)
		}
	}))
	defer second.Close()
	front := newRelayFront(t, g1, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(second.Listener.Addr().String()), Deadline: deadlineIn(200 * time.Millisecond)}
	})
	msg := prepareMsg("SELECT 1")
	if m := errorMessage(t, mustPost(t, front.URL, msg, int64(len(msg)), nil)); !strings.HasPrefix(m, "local answer: ") {
		t.Fatalf("client got %q", m)
	}
	if third.calls.Load() != 0 || hopErrs.Load() == 0 {
		t.Fatalf("third gateway saw %d requests, hop limit hit %d times", third.calls.Load(), hopErrs.Load())
	}

	// A client's own relay header, valid or forged, blocks the relay too.
	key, _ := deriveRelayKey(relayTestKey)
	for i, v := range []string{signRelay(key, time.Now(), "POST", "/quack", "203.0.113.7:1"), "forged"} {
		mustPost(t, front.URL, msg, int64(len(msg)), http.Header{RelayHeader: {v}})
		if _, err := front.result(t, 1+i); !errors.Is(err, ErrRelayHopLimit) {
			t.Fatalf("header %q: %v", v, err)
		}
	}
	if third.calls.Load() != 0 {
		t.Fatal("a request with a relay header reached the third gateway")
	}
}

// Failures before the body went out (nobody listens, no peer known) are
// retried until the deadline and then reported as not sent: the caller
// answers, and a streamed body is still unread.
func TestRelayNotSent(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := ln.Addr().String()
	ln.Close()
	for name, peerFn := range map[string]func(context.Context) (string, bool){
		"connection refused": StaticPeer(closed),
		"no peer":            func(context.Context) (string, bool) { return "", false },
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 })
			var asked atomic.Int32
			var unread atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, err := g.Relay(w, r, RelayRequest{Peer: func(ctx context.Context) (string, bool) { asked.Add(1); return peerFn(ctx) },
					User: "alice", Deadline: deadlineIn(100 * time.Millisecond)})
				if !errors.Is(err, ErrRelayNotSent) {
					t.Errorf("Relay: %v", err)
				}
				b, _ := io.ReadAll(r.Body)
				unread.Store(int64(len(b)))
				writeError(w, "local answer", wire.ExceptionConnection, false)
			}))
			defer srv.Close()
			msg := uploadMsg(64 << 10)
			if m := errorMessage(t, mustPost(t, srv.URL, msg, int64(len(msg)), nil)); m != "local answer" {
				t.Fatalf("client got %q", m)
			}
			if asked.Load() < 2 {
				t.Fatalf("asked for a peer %d times, want retries", asked.Load())
			}
			if unread.Load() != int64(len(msg)) {
				t.Fatalf("the caller could read %d bytes of the body afterwards, want %d", unread.Load(), len(msg))
			}
		})
	}
}

// writeTestCert writes a self-signed certificate (for a host name, never
// for an IP address) and its key.
func writeTestCert(t *testing.T, dir, name string) (certFile, keyFile string, cert tls.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tmpl := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: name}, DNSNames: []string{name + ".quackmux.example"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder})
	certFile, keyFile = filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile, cert
}

// With server.tls the relay speaks HTTPS and accepts only a peer that
// presents this replica's own certificate (by pod IP: no host name check).
// Another certificate fails at once, without a fallback, until the
// certificate file holds the peer's (a rotated Secret).
func TestRelayTLSPin(t *testing.T) {
	dir := t.TempDir()
	certA, keyA, tlsA := writeTestCert(t, dir, "a")
	certB, keyB, _ := writeTestCert(t, dir, "b")
	peer := &relayPeer{}
	peer.Server = httptest.NewUnstartedServer(peer.handler(func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		b := readBody(t, r)
		writeBody(w, successAnswer)
		return b
	}))
	peer.TLS = &tls.Config{Certificates: []tls.Certificate{tlsA}}
	peer.StartTLS()
	defer peer.Close()
	plainPeer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		writeBody(w, successAnswer)
		return nil
	})
	withTLS := func(cert, key string) func(*config.Config) {
		return func(c *config.Config) { c.Server.TLS = &config.TLSConfig{CertFile: cert, KeyFile: key} }
	}
	msg := prepareMsg("SELECT 1")
	relay := func(g *Gateway, addr string) (string, []byte, error) {
		front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
			return RelayRequest{Peer: StaticPeer(addr), User: "alice", Deadline: deadlineIn(2 * time.Second)}
		})
		body := mustPost(t, front.URL, msg, int64(len(msg)), nil)
		out, err := front.result(t, 0)
		return out, body, err
	}

	t.Run("own certificate", func(t *testing.T) {
		g, _ := newRelayGateway(t, withTLS(certA, keyA))
		if g.relay.scheme != "https" {
			t.Fatalf("scheme %q", g.relay.scheme)
		}
		out, body, err := relay(g, peer.addr())
		if out != metrics.OutcomeRelayed || err != nil || !bytes.Equal(body, successAnswer) {
			t.Fatalf("outcome %q, %v", out, err)
		}
		waitBudgetFree(t, g, "alice")
	})
	t.Run("another certificate", func(t *testing.T) {
		before := peer.calls.Load()
		g, logs := newRelayGateway(t, withTLS(certB, keyB))
		start := time.Now()
		out, body, err := relay(g, peer.addr())
		if !errors.Is(err, ErrPeerCertificate) || !errors.Is(err, ErrRelayNotSent) || out != "" {
			t.Fatalf("outcome %q, %v", out, err)
		}
		if errors.Is(err, errRelayDeadline) || errors.Is(err, errRelayStopped) {
			t.Fatalf("a certificate that does not match reads as no peer in time: %v", err)
		}
		if !strings.HasPrefix(errorMessage(t, body), "local answer: ") || peer.calls.Load() != before {
			t.Fatal("the request reached the peer")
		}
		if time.Since(start) > time.Second {
			t.Fatal("a certificate mismatch was retried")
		}
		if !strings.Contains(logs.String(), "another TLS certificate") {
			t.Errorf("no warning:\n%s", logs)
		}
		waitBudgetFree(t, g, "alice")

		// The Secret rotates: the file now holds the peer's certificate.
		pemA, err := os.ReadFile(certA)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(certB, pemA, 0o600); err != nil {
			t.Fatal(err)
		}
		if out, _, err := relay(g, peer.addr()); err == nil {
			t.Fatalf("the file was read again within %v: %q", pinRereadInterval, out)
		}
		g.relay.pins.mu.Lock()
		g.relay.pins.read = time.Time{} // pinRereadInterval passed
		g.relay.pins.mu.Unlock()
		if out, _, err := relay(g, peer.addr()); out != metrics.OutcomeRelayed || err != nil {
			t.Fatalf("after the rotation: outcome %q, %v", out, err)
		}
	})
	t.Run("plain HTTP peer", func(t *testing.T) {
		g, _ := newRelayGateway(t, withTLS(certA, keyA))
		out, _, err := relay(g, plainPeer.addr())
		if !errors.Is(err, ErrRelayNotSent) || plainPeer.calls.Load() != 0 {
			t.Fatalf("outcome %q, %v; peer saw %d requests", out, err, plainPeer.calls.Load())
		}
	})
	t.Run("without TLS", func(t *testing.T) {
		g, _ := newRelayGateway(t, nil)
		if g.relay.scheme != "http" || g.relay.tr.TLSClientConfig != nil {
			t.Fatal("TLS without server.tls")
		}
		if out, _, err := relay(g, plainPeer.addr()); out != metrics.OutcomeRelayed || err != nil {
			t.Fatalf("outcome %q, %v", out, err)
		}
	})
	t.Run("unreadable certificate", func(t *testing.T) {
		cfg, _ := config.Parse([]byte(relayBaseConfig))
		cfg.Server.TLS = &config.TLSConfig{CertFile: filepath.Join(dir, "missing.crt")}
		g := New(Options{Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), SessionKey: relayTestKey})
		if g.relay != nil || g.relayKey == nil {
			t.Fatal("relay set up without a certificate, or the receiving side lost its key")
		}
		_, err := g.Relay(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/quack", bytes.NewReader(msg)),
			RelayRequest{Peer: StaticPeer(peer.addr())})
		if !errors.Is(err, ErrRelayNotSent) {
			t.Fatalf("Relay: %v", err)
		}
	})
}

// When the gateway shuts down (AbortQueries), a relayed query the peer has
// not answered yet is answered with an error that says it may have run;
// other messages (a FETCH) wait for the peer's answer, like forward.
func TestRelayAbortAtShutdown(t *testing.T) {
	for name, tc := range map[string]struct {
		msg     []byte
		typ     wire.MessageType
		aborted bool
	}{
		"prepare":      {prepareMsg("SELECT 1"), wire.TypeInvalid, true}, // taken from the message
		"unknown type": {uploadMsg(64 << 10), wire.TypeInvalid, true},    // streamed: unknown
		"fetch":        {wire.FetchRequest{}.Encode(wire.Header{ConnectionID: "qm"}), wire.TypeFetchRequest, false},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 32 << 10 })
			release := make(chan struct{})
			got := make(chan struct{}, 1)
			peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
				b := readBody(t, r)
				got <- struct{}{}
				select {
				case <-release:
				case <-r.Context().Done():
				}
				writeBody(w, successAnswer)
				return b
			})
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				return RelayRequest{Peer: StaticPeer(peer.addr()), Type: tc.typ}
			})
			go func() {
				<-got
				g.AbortQueries()
				if !tc.aborted {
					time.Sleep(50 * time.Millisecond)
					close(release)
				}
			}()
			body := mustPost(t, front.URL, tc.msg, int64(len(tc.msg)), nil)
			if tc.aborted {
				if m := errorMessage(t, body); !strings.Contains(m, "shutting down") || !strings.Contains(m, "may have run") {
					t.Fatalf("client got %q", m)
				}
				return
			}
			if !bytes.Equal(body, successAnswer) {
				t.Fatalf("client got %x", body)
			}
		})
	}

	// After AbortQueries a query is not relayed at all: the caller answers.
	g, _ := newRelayGateway(t, nil)
	g.AbortQueries()
	msg := prepareMsg("SELECT 1")
	_, err := g.Relay(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/quack", bytes.NewReader(msg)),
		RelayRequest{Peer: StaticPeer("127.0.0.1:1")})
	if !errors.Is(err, ErrRelayNotSent) || !errors.Is(err, errRelayShutdown) {
		t.Fatalf("Relay after AbortQueries: %v", err)
	}
}

// A client that leaves ends the relayed request on the peer as well.
func TestRelayClientGone(t *testing.T) {
	g, _ := newRelayGateway(t, nil)
	peerGone := make(chan struct{})
	peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		b := readBody(t, r)
		<-r.Context().Done()
		close(peerGone)
		return b
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice"}
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for peer.calls.Load() == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	msg := prepareMsg("SELECT 1")
	if _, _, err := clientPost(t, ctx, front.URL, msg, int64(len(msg)), nil); err == nil {
		t.Fatal("the request did not fail")
	}
	select {
	case <-peerGone:
	case <-time.After(30 * time.Second):
		t.Fatal("the peer's request did not end with the client")
	}
	if out, err := front.result(t, 0); out != relayClientGone || err != nil {
		t.Fatalf("outcome %q, %v", out, err)
	}
	waitBudgetFree(t, g, "alice")
}

// A message the caller holds in memory (a handshake) takes no budget and
// may be sent again; HTTP statuses other than 200 never reach the client.
func TestRelayMessageInMemoryAndStatus(t *testing.T) {
	g, _ := newRelayGateway(t, nil)
	hs := wire.ConnectionRequest{AuthString: "tok", MinSupportedVersion: 3, MaxSupportedVersion: 3, ClientID: "c",
		HeartbeatTimeoutSeconds: 60}.Encode(wire.Header{})
	peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
		b := readBody(t, r)
		switch call {
		case 1:
			writeNotReadyMsg(w)
		case 2:
			http.Error(w, "nope", http.StatusBadGateway)
		}
		return b
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		b, _ := io.ReadAll(r.Body)
		return RelayRequest{Peer: StaticPeer(peer.addr()), Message: b, Deadline: deadlineIn(10 * time.Second)}
	})
	if m := errorMessage(t, mustPost(t, front.URL, hs, int64(len(hs)), nil)); !strings.Contains(m, "HTTP 502") ||
		!strings.Contains(m, "may have run") {
		t.Fatalf("client got %q", m)
	}
	if peer.calls.Load() != 2 || !bytes.Equal(peer.body(t, 1), hs) {
		t.Fatalf("peer saw %d requests", peer.calls.Load())
	}
	waitBudgetFree(t, g, "")
}

// Only an answer that the peer marked out of band (NotReadyHeader) as its own
// "not ready" makes the relay send a request again. The same text in an
// ERROR_RESPONSE of an engine (SELECT error('quackmux: gateway is not
// ready')) is the answer to a request that ran: it goes to the client, once.
// The marker never reaches the client.
func TestRelayRetriesOnlyMarkedNotReady(t *testing.T) {
	engineErr := wire.ErrorResponse{Message: notReadyPrefix + ": from an engine", ExceptionType: "Invalid Input"}.Encode()
	for name, tc := range map[string]struct {
		answer  func(w http.ResponseWriter)
		retried bool
	}{
		"marked":                      {writeNotReadyMsg, true},
		"same text without the mark":  {func(w http.ResponseWriter) { writeBody(w, notReadyMsg) }, false},
		"engine error with that text": {func(w http.ResponseWriter) { writeBody(w, engineErr) }, false},
		"mark on another message": {func(w http.ResponseWriter) {
			w.Header().Set(NotReadyHeader, "1")
			writeError(w, "quackmux: something else", wire.ExceptionConnection, false)
		}, false},
		"mark on a result": {func(w http.ResponseWriter) {
			w.Header().Set(NotReadyHeader, "1")
			writeBody(w, successAnswer)
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, nil)
			var first []byte
			peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
				b := readBody(t, r) // the request ran
				if call == 1 {
					tc.answer(w)
					return b
				}
				writeBody(w, successAnswer)
				return b
			})
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
			})
			msg := prepareMsg("SELECT error('quackmux: gateway is not ready')")
			resp, body, err := clientPost(t, context.Background(), front.URL, msg, int64(len(msg)), nil)
			if err != nil {
				t.Fatal(err)
			}
			if resp.Header.Get(NotReadyHeader) != "" {
				t.Fatalf("the client got %s", NotReadyHeader)
			}
			wantCalls := int32(1)
			if tc.retried {
				wantCalls = 2
				first = successAnswer
			} else {
				rec := httptest.NewRecorder()
				tc.answer(rec)
				first = rec.Body.Bytes()
			}
			if n := peer.calls.Load(); n != wantCalls {
				t.Fatalf("peer saw %d requests, want %d", n, wantCalls)
			}
			if !bytes.Equal(body, first) {
				t.Fatalf("client got %x, want %x", body, first)
			}
			if out, err := front.result(t, 0); out != metrics.OutcomeRelayed || err != nil {
				t.Fatalf("outcome %q, %v", out, err)
			}
		})
	}
}

// A streamed body that went out is not sent again after a marked "not
// ready" either: the client gets that answer, without the marker.
func TestRelayStripsTheMarkFromAnAnswerItPasses(t *testing.T) {
	g, _ := newRelayGateway(t, func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 })
	peer := newRelayPeer(t, func(_ int, w http.ResponseWriter, r *http.Request) []byte {
		b := readBody(t, r)
		writeNotReadyMsg(w)
		return b
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second)}
	})
	msg := uploadMsg(64 << 10)
	resp, body, err := clientPost(t, context.Background(), front.URL, msg, int64(len(msg)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if m := errorMessage(t, body); !strings.HasPrefix(m, notReadyPrefix) || resp.Header.Get(NotReadyHeader) != "" {
		t.Fatalf("client got %q with %s %q", m, NotReadyHeader, resp.Header.Get(NotReadyHeader))
	}
	if out, _ := front.result(t, 0); out != metrics.OutcomeRelayFailed {
		t.Fatalf("outcome %q, want %q", out, metrics.OutcomeRelayFailed)
	}
}

// Once RelayRequest.Local reports that this gateway serves, Relay stops
// retrying and hands the request back to be served here: with the message,
// if it read the body into memory; without, if it did not read the body (a
// message the caller holds, a stream the peer did not ask for), which the
// caller can then read whole.
func TestRelayHandsTheRequestBackOnceThisGatewayServes(t *testing.T) {
	upload := uploadMsg(64 << 10)
	hs := wire.ConnectionRequest{AuthString: "tok", MinSupportedVersion: 3, MaxSupportedVersion: 3, ClientID: "c",
		HeartbeatTimeoutSeconds: 60}.Encode(wire.Header{})
	for name, tc := range map[string]struct {
		msg      []byte
		mut      func(*config.Config)
		inMemory bool // the caller holds the message (RelayRequest.Message)
		wantMsg  bool // Relay hands back the message it read
	}{
		"buffered":          {msg: prepareMsg("SELECT 1"), wantMsg: true},
		"message in memory": {msg: hs, inMemory: true},
		"unread stream":     {msg: upload, mut: func(c *config.Config) { c.Server.Upstream.MaxBufferedRequestBytes = 1 << 10 }},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, tc.mut)
			var local atomic.Bool
			peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
				if call == 2 {
					local.Store(true) // this gateway took over meanwhile
				}
				writeNotReadyMsg(w) // like refuseNotReady: the body is never read
				return nil
			})
			var got []byte
			var gotErr error
			var rest []byte
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rq := RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second), Local: local.Load}
				if tc.inMemory {
					rq.Message, _ = io.ReadAll(r.Body)
				}
				_, gotErr = g.Relay(w, r, rq)
				got, _ = serveHere(gotErr)
				rest, _ = io.ReadAll(r.Body)
				writeError(w, "served here", wire.ExceptionConnection, false)
			}))
			defer srv.Close()
			if m := errorMessage(t, mustPost(t, srv.URL, tc.msg, int64(len(tc.msg)), nil)); m != "served here" {
				t.Fatalf("client got %q", m)
			}
			if _, ok := serveHere(gotErr); !ok || !errors.Is(gotErr, ErrRelayNotSent) {
				t.Fatalf("Relay: %v, want the request handed back", gotErr)
			}
			if n := peer.calls.Load(); n != 2 {
				t.Fatalf("peer saw %d requests, want 2 (no attempt once this gateway serves)", n)
			}
			switch {
			case tc.wantMsg:
				if !bytes.Equal(got, tc.msg) {
					t.Fatalf("handed back %d bytes, want the message", len(got))
				}
			case got != nil:
				t.Fatalf("handed back %d bytes, want none", len(got))
			case !tc.inMemory && !bytes.Equal(rest, tc.msg):
				t.Fatalf("the caller could read %d bytes of the body afterwards, want %d", len(rest), len(tc.msg))
			}
			waitBudgetFree(t, g, "alice")
		})
	}
}

// Once RelayRequest.Hold reports false (the handover gave up), Relay tries no
// further attempt. Only a request that waited until its deadline, or was
// stopped so, reports errRelayDeadline or errRelayStopped; a peer that
// presents another certificate does not.
func TestRelayStopsWhenRequestsAreNoLongerHeld(t *testing.T) {
	g, _ := newRelayGateway(t, nil)
	var holding atomic.Bool
	holding.Store(true)
	peer := newRelayPeer(t, func(call int, w http.ResponseWriter, r *http.Request) []byte {
		if call == 2 {
			holding.Store(false)
		}
		writeNotReadyMsg(w)
		return nil
	})
	front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
		return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Deadline: deadlineIn(10 * time.Second), Hold: holding.Load}
	})
	msg := prepareMsg("SELECT 1")
	start := time.Now()
	mustPost(t, front.URL, msg, int64(len(msg)), nil)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("relay went on for %s after holding ended", d)
	}
	if _, err := front.result(t, 0); !errors.Is(err, errRelayStopped) {
		t.Fatalf("Relay: %v, want errRelayStopped", err)
	}
	if n := peer.calls.Load(); n != 2 {
		t.Fatalf("peer saw %d requests, want 2", n)
	}

	// Without a peer until the deadline: errRelayDeadline.
	_, err := g.Relay(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/quack", bytes.NewReader(msg)),
		RelayRequest{Peer: func(context.Context) (string, bool) { return "", false }, Deadline: deadlineIn(50 * time.Millisecond)})
	if !errors.Is(err, ErrRelayNotSent) || !errors.Is(err, errRelayDeadline) || !errors.Is(err, errNoPeer) {
		t.Fatalf("Relay without a peer: %v", err)
	}
}

// With FallbackOnFailure (the HEARTBEAT or DISCONNECT of a session the
// relaying gateway knows), every attempt that fails, also after the request
// went out, ends the relay with ErrRelayNotSent and leaves the answer to the
// caller instead of an error answer of the relay; AttemptDeadline ends the
// wait for a peer that does not answer. Nothing is written to the client.
func TestRelayFallbackOnFailure(t *testing.T) {
	stall := make(chan struct{})
	t.Cleanup(func() { close(stall) })
	for name, handle := range map[string]func(int, http.ResponseWriter, *http.Request) []byte{
		"hang-up after the body": func(_ int, w http.ResponseWriter, r *http.Request) []byte { return hangUp(t, w, r) },
		"unexpected status": func(_ int, w http.ResponseWriter, r *http.Request) []byte {
			b := readBody(t, r)
			http.Error(w, "nope", http.StatusBadGateway)
			return b
		},
		"broken answer": func(_ int, w http.ResponseWriter, r *http.Request) []byte {
			b := readBody(t, r)
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(wire.EncodeEmpty(wire.Header{Type: wire.TypeSuccessResponse}))
			w.(http.Flusher).Flush()
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
			return b
		},
		"no answer": func(_ int, w http.ResponseWriter, r *http.Request) []byte {
			b := readBody(t, r)
			select {
			case <-stall:
			case <-r.Context().Done():
			}
			return b
		},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := newRelayGateway(t, nil)
			peer := newRelayPeer(t, handle)
			front := newRelayFront(t, g, func(r *http.Request) RelayRequest {
				by := deadlineIn(300 * time.Millisecond)
				return RelayRequest{Peer: StaticPeer(peer.addr()), User: "alice", Type: wire.TypeHeartbeatRequest,
					Deadline: by, AttemptDeadline: by, FallbackOnFailure: true}
			})
			msg := wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: "qmTestConnection"})
			start := time.Now()
			if m := errorMessage(t, mustPost(t, front.URL, msg, int64(len(msg)), nil)); !strings.HasPrefix(m, "local answer: ") {
				t.Fatalf("client got %q, want the caller's answer", m)
			}
			if d := time.Since(start); d > 2*time.Second {
				t.Fatalf("answered after %s with an attempt deadline of 300ms", d)
			}
			if _, err := front.result(t, 0); !errors.Is(err, ErrRelayNotSent) {
				t.Fatalf("Relay: %v", err)
			}
			if n := peer.calls.Load(); n != 1 {
				t.Fatalf("peer saw %d requests, want 1: a request that went out is not sent again", n)
			}
			waitBudgetFree(t, g, "alice")
		})
	}
}
