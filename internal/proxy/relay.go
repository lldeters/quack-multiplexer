package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"quackmux/internal/config"
	"quackmux/internal/metrics"
	"quackmux/internal/policy"
	"quackmux/internal/wire"
)

// The relay forwards a Quack request byte for byte to the gateway replica
// that serves (the leader, or the successor of a leader that hands over),
// and copies its answer back. Its rules follow from the client:
//
//   - Every failure is answered with an ERROR_RESPONSE and HTTP 200, and a
//     request is never left without an answer: libcurl may send a request
//     again on a new connection when a reused one closed before any answer,
//     which would run a query twice (docs/research-notes.md).
//   - A body that went out is never sent again. A failure after that is
//     answered with an error that says the request may have run.
//   - Before any byte of the body went out, the relay may try again (until
//     the caller's deadline), or report the request as not sent: the caller
//     then answers it, and it did not run.
//   - It sends a request that went out again only after the peer said, out of
//     band (NotReadyHeader), that it did not serve it: the text of an
//     ERROR_RESPONSE can come from an engine (error('...') in a query).
//
// The receiving gateway trusts the client address the relay forwards in
// RelayHeader only when the header carries a valid HMAC under a key derived
// from the shared session key, and a request that carries the header is
// never relayed again (hop limit 1).

// RelayHeader is the header a relaying gateway adds to the request:
//
//	v1;ts=<unix seconds>;addr=<client address, query-escaped>;mac=<base64url>
//
// The mac is an HMAC-SHA256, keyed with a key derived from the session key,
// over the version, the timestamp, the method, the path and the address.
const RelayHeader = "X-Quackmux-Relay"

const (
	relayVersion = "v1"
	// relayMaxSkew is how far the timestamp of a relay header may lie from
	// the receiving gateway's clock.
	relayMaxSkew = 60 * time.Second
	// relayKeyInfo derives the HMAC key from the session key, which seals
	// connection ids: the raw key never serves two purposes.
	relayKeyInfo = "quackmux/relay-hmac/v1"

	// relayExpectContinueBytes: larger bodies, and every streamed one, are
	// sent with "Expect: 100-continue". A gateway that answers without
	// reading the body (one that does not serve answers "not ready" that
	// way) then never gets it: a streamed body stays unread and may still be
	// sent, and a large buffered one is not sent in vain.
	relayExpectContinueBytes = 1 << 20

	// relayRetryMin and relayRetryMax bound the wait between attempts.
	relayRetryMin = 100 * time.Millisecond
	relayRetryMax = 500 * time.Millisecond

	// relaySettleTimeout bounds the wait for the transport to let go of a
	// body after an attempt (it closes it once it has sent it, or given up).
	// A body it still holds then counts as sent.
	relaySettleTimeout = 2 * time.Second

	// pinRereadInterval rate-limits re-reading the certificate file when a
	// peer presents another certificate (a rotation of the Secret).
	pinRereadInterval = 10 * time.Second

	// relayWarnInterval rate-limits warnings that clients can trigger (an
	// invalid relay header) or that repeat for every request (a peer
	// certificate that does not match).
	relayWarnInterval = time.Minute
)

// notReadyPrefix starts the message of the answer of a gateway that does
// not serve (refuseNotReady, refuseHeld). With NotReadyHeader such an answer
// makes the relay try again: the request did not run.
const notReadyPrefix = "quackmux: gateway is not ready"

// Results of a relay, as quackmux_relay_seconds counts them (besides
// metrics.OutcomeRelayed and metrics.OutcomeRelayFailed).
const (
	relayNotSent     = "not_sent"
	relayClientGone  = "client_gone"
	relayClientError = "client_error"
)

var (
	// ErrRelayNotSent is wrapped by every error Relay returns: the request
	// went nowhere (it did not run), nothing was written to the client, and
	// the caller must answer it.
	ErrRelayNotSent = errors.New("quackmux: the request was not relayed")
	// ErrRelayHopLimit: the request reached this gateway through a relay;
	// it is never relayed again.
	ErrRelayHopLimit = fmt.Errorf("%w: it was relayed to this gateway already (hop limit)", ErrRelayNotSent)
	// ErrPeerCertificate: the peer presented a TLS certificate other than
	// this replica's own. The relay does not fall back to an unverified
	// connection.
	ErrPeerCertificate = errors.New("the peer gateway's TLS certificate is not this replica's own (server.tls)")

	errNoPeer          = errors.New("no gateway serves")
	errRelayDisabled   = errors.New("relaying is not available")
	errRelayShutdown   = errors.New("the gateway is shutting down")
	errRelayDeadline   = errors.New("no gateway took the request before the deadline")
	errRelayStopped    = errors.New("requests are no longer held (RelayRequest.Hold)")
	errRelayHeader     = errors.New("malformed relay header")
	errRelayMAC        = errors.New("relay header with an invalid signature (another session key?)")
	errRelayStale      = errors.New("relay header outside the allowed clock skew of 60s (clocks of the replicas apart?)")
	errRelayDuplicated = errors.New("more than one relay header")
)

// RelayRequest describes a request to relay.
type RelayRequest struct {
	// Peer returns the address (host:port) of the gateway that serves now,
	// or false while none does; ctx bounds how long it may take to find out
	// (a lookup that ctx cuts short counts as none). Relay asks it before
	// every attempt, and waits for one until Deadline.
	Peer func(ctx context.Context) (addr string, ok bool)
	// Message is the whole Quack message, if the caller holds it in memory
	// (the handshake handleConnect has read). It may always be sent again,
	// and takes no buffer budget.
	Message []byte
	// Body is the whole Quack message as a reader of which nothing has been
	// consumed (r.Body, or a bufio.Reader that only peeked at it), and
	// ContentLength its length (-1: unknown). If Message and Body are both
	// nil, Relay reads r.Body with r.ContentLength. Bodies up to
	// server.upstream.maxBufferedRequestBytes are read into memory within
	// the buffer budget, so that they can be sent again; others are
	// streamed and go out at most once.
	Body          io.Reader
	ContentLength int64
	// Type is the message type, if the caller knows it (TypeInvalid: Relay
	// takes it from a message in memory). A PREPARE, and a streamed message
	// of unknown type, is answered with an error when the gateway shuts
	// down (AbortQueries) before the peer answered, like forward does.
	Type wire.MessageType
	// User is the user a buffered body counts against in the buffer
	// budget's share per user. Empty: one share for all such requests.
	User string
	// Deadline bounds the retries: after an answer "not ready" from the peer
	// or a failure before the body went out, Relay tries again until then.
	// Zero: one attempt. It also bounds how long Peer may take.
	Deadline time.Time
	// AttemptDeadline, if set, bounds each attempt besides the client's
	// context: the lookup of the peer, and the wait for the start of its
	// answer (which is then copied to the client). An attempt that reaches
	// it fails like one whose connection broke.
	AttemptDeadline time.Time
	// FallbackOnFailure marks a request that the caller can answer itself
	// and that may run twice (a HEARTBEAT or a DISCONNECT of a session it
	// knows): an attempt that fails after the request went out, or that got
	// no answer the client could use, ends Relay with an error, as if
	// nothing had been sent, instead of an error answer of the relay. The
	// request may then have run on the peer; the caller answers it.
	FallbackOnFailure bool
	// Local, if set, reports whether this gateway serves now. Before every
	// attempt Relay asks it, and once it reports true, Relay stops and
	// returns an error that serveHere matches, if the request can still be
	// served here: its body is in memory or was not read at all.
	Local func() bool
	// Hold, if set, reports whether the request may still wait for a
	// gateway that serves (Options.MayHold). Once it reports false, Relay
	// tries no further attempt.
	Hold func() bool
}

// serveHereError is what Relay returns when RelayRequest.Local reported that
// this gateway serves now: the request went nowhere, nothing was written,
// and the caller serves it here.
type serveHereError struct {
	// msg is the whole message if Relay read it from the body into memory
	// (the body is consumed); nil if Relay did not read the body (a message
	// the caller holds, or a stream of which nothing was read).
	msg []byte
}

func (e *serveHereError) Error() string {
	return ErrRelayNotSent.Error() + ": this gateway serves now"
}

func (e *serveHereError) Unwrap() error { return ErrRelayNotSent }

// serveHere reports whether err asks the caller of Relay to serve the
// request here, and returns the message Relay read (see serveHereError).
func serveHere(err error) (msg []byte, ok bool) {
	var e *serveHereError
	if errors.As(err, &e) {
		return e.msg, true
	}
	return nil, false
}

// StaticPeer returns a RelayRequest.Peer that always names addr.
func StaticPeer(addr string) func(context.Context) (string, bool) {
	return func(context.Context) (string, bool) { return addr, true }
}

// IsRelayed reports whether r carries a relay header, valid or not. Such a
// request is never relayed again (hop limit 1): an invalid header may come
// from a peer whose clock or key is off, and relaying it once more could
// send it in a circle. Only a valid header makes the gateway trust the
// client address in it (see attributeRelayed).
func IsRelayed(r *http.Request) bool {
	_, ok := r.Header[RelayHeader]
	return ok
}

// deriveRelayKey derives the HMAC key of relay headers from the session key.
func deriveRelayKey(sessionKey []byte) ([]byte, error) {
	if len(sessionKey) < 16 {
		return nil, fmt.Errorf("session key must be at least 16 bytes, got %d", len(sessionKey))
	}
	return hkdf.Key(sha256.New, sessionKey, nil, relayKeyInfo, sha256.Size)
}

// relayMAC computes the HMAC of a relay header. Every field is length
// prefixed: no two different headers share an input.
func relayMAC(key []byte, ts int64, method, path, addr string) []byte {
	m := hmac.New(sha256.New, key)
	var n [binary.MaxVarintLen64]byte
	for _, f := range []string{relayVersion, strconv.FormatInt(ts, 10), method, path, addr} {
		m.Write(n[:binary.PutUvarint(n[:], uint64(len(f)))])
		m.Write([]byte(f))
	}
	return m.Sum(nil)
}

// signRelay returns the value of RelayHeader for a request with method and
// path from the client at addr.
func signRelay(key []byte, now time.Time, method, path, addr string) string {
	ts := now.Unix()
	return relayVersion + ";ts=" + strconv.FormatInt(ts, 10) + ";addr=" + url.QueryEscape(addr) +
		";mac=" + base64.RawURLEncoding.EncodeToString(relayMAC(key, ts, method, path, addr))
}

// verifyRelay checks a relay header and returns the client address in it.
func verifyRelay(key []byte, now time.Time, method, path, value string) (string, error) {
	parts := strings.Split(value, ";")
	if len(parts) != 4 || parts[0] != relayVersion {
		return "", errRelayHeader
	}
	tsText, ok1 := strings.CutPrefix(parts[1], "ts=")
	addrText, ok2 := strings.CutPrefix(parts[2], "addr=")
	macText, ok3 := strings.CutPrefix(parts[3], "mac=")
	if !ok1 || !ok2 || !ok3 {
		return "", errRelayHeader
	}
	ts, err := strconv.ParseInt(tsText, 10, 64)
	if err != nil {
		return "", errRelayHeader
	}
	addr, err := url.QueryUnescape(addrText)
	if err != nil || addr == "" {
		return "", errRelayHeader
	}
	mac, err := base64.RawURLEncoding.DecodeString(macText)
	if err != nil {
		return "", errRelayHeader
	}
	if !hmac.Equal(mac, relayMAC(key, ts, method, path, addr)) {
		return "", errRelayMAC
	}
	// The timestamp is checked after the signature: a stale header that a
	// peer signed points at clocks that are apart, not at a forgery.
	if d := now.Sub(time.Unix(ts, 0)); d > relayMaxSkew || d < -relayMaxSkew {
		return "", errRelayStale
	}
	return addr, nil
}

// attributeRelayed returns r with the client address a peer gateway
// forwarded as RemoteAddr, if r carries a valid relay header; otherwise r
// itself. Audit, logs and the session record then name the real client. An
// invalid header (a client's forgery, or a peer whose clock or key is off)
// is ignored, with a rate-limited warning.
func (g *Gateway) attributeRelayed(r *http.Request) *http.Request {
	vals, ok := r.Header[RelayHeader]
	if !ok {
		return r
	}
	var addr string
	var err error
	switch {
	case g.relayKey == nil:
		err = errors.New("this gateway has no session key")
	case len(vals) != 1:
		err = errRelayDuplicated
	default:
		addr, err = g.verifyRelay(r.Method, r.URL.Path, vals[0])
	}
	if err != nil {
		g.warnRelay(&g.relayHeaderWarned, "ignoring an invalid "+RelayHeader+" header: the request counts as coming from the address it came from",
			"remote", r.RemoteAddr, "err", err)
		return r
	}
	g.log.Debug("request relayed by a peer gateway", "peer", r.RemoteAddr, "remote", addr)
	// A shallow copy (handlers must not modify r) that remembers the valid
	// header (relayedByPeer).
	r2 := r.WithContext(context.WithValue(r.Context(), relayedKey{}, true))
	r2.RemoteAddr = addr
	return r2
}

// relayedKey marks the context of a request with a valid relay header.
type relayedKey struct{}

// relayedByPeer reports whether r carries a valid relay header: a peer
// gateway relayed it (attributeRelayed). IsRelayed also reports invalid
// headers.
func relayedByPeer(r *http.Request) bool {
	v, _ := r.Context().Value(relayedKey{}).(bool)
	return v
}

// verifyRelay checks a relay header under the current key and, if its
// signature does not match, under each previous one (a rotation of the
// session key).
func (g *Gateway) verifyRelay(method, path, value string) (string, error) {
	now := g.now()
	addr, err := verifyRelay(g.relayKey, now, method, path, value)
	for _, key := range g.relayPreviousKeys {
		if !errors.Is(err, errRelayMAC) {
			break
		}
		addr, err = verifyRelay(key, now, method, path, value)
	}
	return addr, err
}

// warnRelay logs a warning at most once per relayWarnInterval per clock.
func (g *Gateway) warnRelay(last *atomic.Int64, msg string, args ...any) {
	now := time.Now().UnixNano()
	prev := last.Load()
	if now-prev < int64(relayWarnInterval) || !last.CompareAndSwap(prev, now) {
		return
	}
	g.log.Warn(msg, args...)
}

// relayTransport is the client side of the relay: a dedicated HTTP
// transport that pools keep-alive connections to peers.
type relayTransport struct {
	scheme string
	tr     *http.Transport
	pins   *certPins // nil without TLS

	// retryMin and retryMax bound the wait between attempts (tests shorten
	// them).
	retryMin, retryMax time.Duration
}

// newRelayTransport builds the transport to peers: HTTPS pinned to this
// replica's own certificate if server.tls is set, plain HTTP otherwise.
func newRelayTransport(cfg *config.Config) (*relayTransport, error) {
	sc := cfg.Server
	dial := sc.Upstream.DialTimeout.Duration
	if dial <= 0 {
		dial = 5 * time.Second
	}
	// Idle connections are dropped well before the peer's server.idleTimeout
	// would close them: a request sent on a connection that the peer closes
	// at that moment counts as sent, and fails.
	idle := 90 * time.Second
	if it := sc.IdleTimeout.Duration; it > 0 {
		idle = min(idle, it/2)
	}
	perHost := sc.Upstream.MaxIdleConnsPerEngine
	if perHost <= 0 {
		perHost = 256 // FETCH long-polls of a client (up to 256 per session)
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true) // the relay copies bodies and lengths byte for byte
	t := &relayTransport{
		scheme: "http",
		tr: &http.Transport{
			Proxy:               nil, // peers are reached directly, never through HTTP_PROXY
			DialContext:         (&net.Dialer{Timeout: dial, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        0, // unlimited in total, bounded per peer below
			MaxIdleConnsPerHost: perHost,
			IdleConnTimeout:     idle,
			TLSHandshakeTimeout: 10 * time.Second,
			// The peer asks for the body as soon as its handler reads it; a
			// peer that does not answer within this gets it anyway.
			ExpectContinueTimeout: time.Second,
			// No ResponseHeaderTimeout: a PREPARE or FETCH waits for its
			// engine as long as it takes, as without the relay. The client's
			// own timeout and its context bound it.
			DisableCompression: true,
			Protocols:          protocols,
			WriteBufferSize:    64 << 10,
			ReadBufferSize:     64 << 10,
		},
		retryMin: relayRetryMin,
		retryMax: relayRetryMax,
	}
	if sc.TLS != nil {
		pins, err := newCertPins(sc.TLS.CertFile)
		if err != nil {
			return nil, err
		}
		t.scheme = "https"
		t.pins = pins
		t.tr.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
			// Peers are addressed by pod IP, which the certificate does not
			// name, and all replicas mount the same Secret: instead of the
			// usual chain and host name verification, VerifyConnection pins
			// the leaf to this replica's own certificate. A mismatch fails
			// the handshake; there is no fallback to an unverified
			// connection.
			InsecureSkipVerify: true, // replaced by the pin in VerifyConnection
			VerifyConnection:   pins.verify,
		}
	}
	return t, nil
}

// certPins holds the certificates a peer may present: this replica's own,
// as the gateway started, and the one the certificate file holds now (a
// rotated Secret: a successor that started after the rotation presents the
// new certificate while this process still serves the old one).
type certPins struct {
	file string

	mu   sync.Mutex
	own  []byte    // DER of the leaf when the gateway started
	cur  []byte    // DER of the leaf the file held when last read
	read time.Time // when the file was last read
}

func newCertPins(file string) (*certPins, error) {
	leaf, err := readLeaf(file)
	if err != nil {
		return nil, err
	}
	return &certPins{file: file, own: leaf, cur: leaf, read: time.Now()}, nil
}

// readLeaf returns the DER of the first certificate in a PEM file.
func readLeaf(file string) ([]byte, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("server.tls certificate: %w", err)
	}
	for {
		var blk *pem.Block
		blk, b = pem.Decode(b)
		if blk == nil {
			return nil, fmt.Errorf("server.tls certificate: %s holds no PEM certificate", file)
		}
		if blk.Type != "CERTIFICATE" {
			continue
		}
		if _, err := x509.ParseCertificate(blk.Bytes); err != nil {
			return nil, fmt.Errorf("server.tls certificate %s: %w", file, err)
		}
		return blk.Bytes, nil
	}
}

// verify is the tls.Config.VerifyConnection of the relay: the peer's leaf
// must be one of the pinned certificates.
func (p *certPins) verify(cs tls.ConnectionState) error {
	if len(cs.PeerCertificates) == 0 {
		return ErrPeerCertificate
	}
	leaf := cs.PeerCertificates[0].Raw
	p.mu.Lock()
	defer p.mu.Unlock()
	if bytes.Equal(leaf, p.own) || bytes.Equal(leaf, p.cur) {
		return nil
	}
	if now := time.Now(); now.Sub(p.read) >= pinRereadInterval {
		p.read = now
		if cur, err := readLeaf(p.file); err == nil {
			p.cur = cur
		}
		if bytes.Equal(leaf, p.cur) {
			return nil
		}
	}
	return ErrPeerCertificate
}

// initRelay sets up both sides of the relay from the session key and the
// previous ones (which only authenticate relay headers).
func (g *Gateway) initRelay(sessionKey []byte, previous [][]byte) {
	if len(sessionKey) == 0 {
		g.relayErr = errors.New("no session key")
		return
	}
	key, err := deriveRelayKey(sessionKey)
	if err != nil {
		g.relayErr = err
		g.log.Warn("relaying between gateway replicas is disabled", "err", err)
		return
	}
	for _, p := range previous {
		pk, err := deriveRelayKey(p)
		if err != nil {
			g.log.Warn("a previous session key cannot authenticate relay headers", "err", err)
			continue
		}
		g.relayPreviousKeys = append(g.relayPreviousKeys, pk)
	}
	g.relayKey = key
	t, err := newRelayTransport(g.cfg)
	if err != nil {
		g.relayErr = err
		g.log.Error("relaying to other gateway replicas is disabled", "err", err)
		return
	}
	g.relay = t
}

// budgetHold returns a buffered body's budget once the last of its holders
// (Relay itself, and every attempt until the transport closes its body)
// lets go of it.
type budgetHold struct {
	refs    atomic.Int32
	release func()
}

func newBudgetHold(release func()) *budgetHold {
	h := &budgetHold{release: release}
	h.refs.Store(1)
	return h
}

func (h *budgetHold) acquire() { h.refs.Add(1) }

func (h *budgetHold) drop() {
	if h.refs.Add(-1) == 0 {
		h.release()
	}
}

// relayPayload is the message Relay sends, as often as it may.
type relayPayload struct {
	buf    []byte    // the whole message in memory; nil: stream
	read   bool      // buf was read from the request's body (not handed in)
	stream io.Reader // the message, read at most once
	// streamed counts what was read of stream.
	streamed *countingReader
	size     int64 // its length; -1: unknown
	typ      wire.MessageType
	hold     *budgetHold // the budget of buf; nil: none
}

// local returns what the caller needs to serve the request here instead,
// and whether it can: the message in memory, or a stream of which nothing
// was read (msg nil, like a message the caller handed in).
func (p *relayPayload) local() (msg []byte, ok bool) {
	switch {
	case p.buf != nil && p.read:
		return p.buf, true
	case p.buf != nil:
		return nil, true
	}
	return nil, p.streamed.n.Load() == 0
}

// abortable reports whether AbortQueries cuts the relay off with an answer.
func (p *relayPayload) abortable() bool {
	return p.typ == wire.TypePrepareRequest || p.typ == wire.TypeInvalid
}

// done lets go of the payload's budget (Relay's own hold).
func (p *relayPayload) done() {
	if p.hold != nil {
		p.hold.drop()
	}
}

// body returns the body of one attempt.
func (p *relayPayload) body() *relayBody {
	b := &relayBody{closed: make(chan struct{})}
	if p.buf != nil {
		b.r = bytes.NewReader(p.buf)
	} else {
		b.r = p.stream
	}
	if p.hold != nil {
		p.hold.acquire()
		b.onClose = p.hold.drop
	}
	return b
}

// relayBody is the request body of one attempt, as the transport reads it
// (in its own goroutine, possibly after RoundTrip returned). It counts what
// the transport read, and tells when the transport let go of it. Closing it
// leaves the client's body alone: the server owns that.
type relayBody struct {
	r       io.Reader
	n       atomic.Int64
	once    sync.Once
	closed  chan struct{}
	onClose func()
}

func (b *relayBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.n.Add(int64(n))
	return n, err
}

func (b *relayBody) Close() error {
	b.once.Do(func() {
		if b.onClose != nil {
			b.onClose()
		}
		close(b.closed)
	})
	return nil
}

// settle waits until the transport let go of the body, and returns how many
// bytes it read; -1 if it still holds the body after relaySettleTimeout
// (it may yet send it).
func (b *relayBody) settle() int64 {
	t := time.NewTimer(relaySettleTimeout)
	defer t.Stop()
	select {
	case <-b.closed:
		return b.n.Load()
	case <-t.C:
		if n := b.n.Load(); n > 0 {
			return n
		}
		return -1
	}
}

// messageType reads the type from the start of a Quack message.
func messageType(b []byte) wire.MessageType {
	if len(b) >= 3 && b[0] == 0x01 && b[1] == 0x00 && b[2] < 0x80 {
		return wire.MessageType(b[2])
	}
	return wire.TypeInvalid
}

// relayPayloadOf reads what rq describes: a body that fits
// server.upstream.maxBufferedRequestBytes and the buffer budget into memory,
// anything else as a stream.
func (g *Gateway) relayPayloadOf(r *http.Request, rq RelayRequest) (*relayPayload, error) {
	p := &relayPayload{typ: rq.Type}
	if rq.Message != nil {
		p.buf, p.size = rq.Message, int64(len(rq.Message))
	} else {
		src, size := rq.Body, rq.ContentLength
		if src == nil {
			src, size = r.Body, r.ContentLength
		}
		uc := g.cfg.Server.Upstream
		user := rq.User
		if size >= 0 && uc.MaxBufferedRequestBytes > 0 && size <= uc.MaxBufferedRequestBytes && g.buffers.tryAcquire(user, size) {
			p.hold = newBudgetHold(func() { g.buffers.release(user, size) })
			buf := make([]byte, size)
			if _, err := io.ReadFull(src, buf); err != nil {
				p.hold.drop()
				return nil, err
			}
			p.buf, p.size, p.read = buf, size, true
		} else {
			if size >= 0 {
				src = io.LimitReader(src, size) // the transport never reads past the message
			}
			p.streamed = &countingReader{r: src}
			p.stream, p.size = p.streamed, size
		}
	}
	if p.typ == wire.TypeInvalid && p.buf != nil {
		p.typ = messageType(p.buf)
	}
	return p, nil
}

// Relay forwards a Quack request to the gateway that rq.Peer names and
// copies its answer to w.
//
// It returns the outcome for quackmux_requests_total and a nil error when
// the client got an answer (or left): metrics.OutcomeRelayed when it is the
// peer's, metrics.OutcomeRelayFailed when it is an error of the relay
// (after the body went out it says that the request may have run), or
// "client_gone"/"client_error". An answer that breaks off midway, after its
// headers went to the client, aborts the response (panic with
// http.ErrAbortHandler) like forward does.
//
// It returns an error wrapping ErrRelayNotSent when the request went
// nowhere: no peer until the deadline, no connection, the peer's
// certificate did not match, every answer was "not ready", the gateway
// shuts down, rq.Hold reported false, rq.Local reported true (see
// serveHere), or the request was relayed already (ErrRelayHopLimit). The
// request did not run (with rq.FallbackOnFailure: it may have run on the
// peer, see there), nothing was written to w, and the caller must answer
// it. A streamed body is then still unread; a buffered one may have been
// read. An error that wraps errRelayDeadline or errRelayStopped means that
// no peer took the request in time; others, that relaying failed.
//
// An answer "not ready" from the peer (NotReadyHeader), and a failure
// before any byte of the body went out, are retried until rq.Deadline (the
// peer is asked again each time). A body that went out is never sent again.
func (g *Gateway) Relay(w http.ResponseWriter, r *http.Request, rq RelayRequest) (outcome string, err error) {
	start := g.now()
	result := metrics.OutcomeRelayFailed // what an aborted answer (a panic) leaves
	defer func() { g.observeRelay(result, start) }()
	if IsRelayed(r) {
		result = relayNotSent
		return "", ErrRelayHopLimit
	}
	if g.relay == nil {
		result = relayNotSent
		return "", fmt.Errorf("%w: %w: %v", ErrRelayNotSent, errRelayDisabled, g.relayErr)
	}
	p, err := g.relayPayloadOf(r, rq)
	if err != nil {
		// The client broke off its message: it ran nowhere, and the server
		// closes the connection (as forward does).
		result = relayClientError
		return relayClientError, nil
	}
	defer p.done()

	ctx := r.Context()
	wait := g.relay.retryMin
	var last error
	for {
		if p.abortable() && g.abortCtx.Err() != nil {
			result = relayNotSent
			return "", fmt.Errorf("%w: %w", ErrRelayNotSent, errRelayShutdown)
		}
		if rq.Local != nil && rq.Local() {
			// This gateway serves now (a follower that took over): the
			// request is served here, unless a streamed body went out in
			// part (which Relay never sends again; a retry implies that
			// nothing of it went out).
			result = relayNotSent
			if msg, ok := p.local(); ok {
				return "", &serveHereError{msg: msg}
			}
			return "", fmt.Errorf("%w: %w: this gateway serves now, but part of the streamed body went out",
				ErrRelayNotSent, errRelayStopped)
		}
		if rq.Hold != nil && !rq.Hold() {
			result = relayNotSent
			return "", fmt.Errorf("%w: %w: %w", ErrRelayNotSent, errRelayStopped, cmp.Or(last, errNoPeer))
		}
		addr, ok := "", false
		if rq.Peer != nil {
			addr, ok = g.relayPeer(ctx, rq)
		}
		if !ok || addr == "" {
			last = errNoPeer
		} else {
			out, step, err := g.relayOnce(w, r, p, addr, rq.AttemptDeadline, rq.FallbackOnFailure)
			switch step {
			case stepAnswered:
				result = out
				return out, nil
			case stepGiveUp:
				result = relayNotSent
				return "", fmt.Errorf("%w: %w", ErrRelayNotSent, err)
			}
			last = err
		}
		left := time.Until(rq.Deadline)
		if rq.Deadline.IsZero() || left <= 0 {
			result = relayNotSent
			return "", fmt.Errorf("%w: %w: %w", ErrRelayNotSent, errRelayDeadline, last)
		}
		g.log.Debug("relay attempt went nowhere, trying again", "peer", addr, "err", last)
		t := time.NewTimer(min(wait, left))
		var abort <-chan struct{}
		if p.abortable() {
			abort = g.abortCtx.Done()
		}
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			result = relayClientGone
			return relayClientGone, nil
		case <-abort:
			t.Stop() // checked at the top of the loop
		}
		wait = min(2*wait, g.relay.retryMax)
	}
}

// relayPeer asks rq.Peer for the gateway that serves, for at most as long
// as rq.Deadline and rq.AttemptDeadline allow and the client waits.
func (g *Gateway) relayPeer(ctx context.Context, rq RelayRequest) (string, bool) {
	by := rq.Deadline
	if a := rq.AttemptDeadline; !a.IsZero() && (by.IsZero() || a.Before(by)) {
		by = a
	}
	if !by.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, by)
		defer cancel()
	}
	return rq.Peer(ctx)
}

func (g *Gateway) observeRelay(result string, start time.Time) {
	if g.met == nil {
		return
	}
	g.met.RelaySeconds.WithLabelValues(result).Observe(g.now().Sub(start).Seconds())
}

// relayStep is what an attempt leaves to Relay.
type relayStep int

const (
	stepAnswered relayStep = iota // the client got an answer, or left
	stepRetry                     // nothing went out: the request may be sent again
	// stepGiveUp: nothing went out (with FallbackOnFailure: or no usable
	// answer came back), and another attempt would not help.
	stepGiveUp
)

// relayOnce sends the request to addr once. deadline, if set, ends the
// wait for the start of the answer (RelayRequest.AttemptDeadline); with
// fallback, a failure after the request went out, and an answer the client
// could not use, are returned as stepGiveUp (RelayRequest.FallbackOnFailure).
func (g *Gateway) relayOnce(w http.ResponseWriter, r *http.Request, p *relayPayload, addr string,
	deadline time.Time, fallback bool) (string, relayStep, error) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stopAbort := func() bool { return true }
	if p.abortable() {
		// A query relayed when the gateway shuts down is answered with an
		// error (see AbortQueries), never cut off.
		stopAbort = context.AfterFunc(g.abortCtx, cancel)
	}
	stopDeadline := func() bool { return true }
	if !deadline.IsZero() {
		stopDeadline = time.AfterFunc(time.Until(deadline), cancel).Stop
	}
	b := p.body()
	req, err := g.relayRequest(ctx, r, addr, p, b)
	if err != nil {
		stopAbort()
		stopDeadline()
		b.Close()
		return "", stepGiveUp, err
	}
	resp, err := g.relay.tr.RoundTrip(req)
	aborted := !stopAbort() // the answer (or the failure) is in: a shutdown no longer cuts it off
	if err != nil {
		stopDeadline()
		sent := b.settle()
		switch {
		case r.Context().Err() != nil:
			return relayClientGone, stepAnswered, nil
		case sent != 0 && fallback:
			return "", stepGiveUp, fmt.Errorf("the request went out, but the serving gateway did not answer it: %w", err)
		case sent != 0:
			g.log.Warn("relaying a request failed after it was sent", "peer", addr, "remote", r.RemoteAddr, "type", p.typ, "err", err)
			msg := "quackmux: the connection to the serving gateway broke after the request was sent; it may have run: " + err.Error()
			if aborted {
				msg = "quackmux: the gateway is shutting down; the request was relayed to the serving gateway, cancelled, and may have run."
			}
			writeError(w, msg, wire.ExceptionConnection, false)
			return metrics.OutcomeRelayFailed, stepAnswered, nil
		case aborted:
			return "", stepGiveUp, errRelayShutdown
		case errors.Is(err, ErrPeerCertificate):
			g.warnRelay(&g.relayPinWarned, "relaying to another gateway replica failed: it presents another TLS certificate "+
				"than this replica (all replicas must mount the same server.tls Secret; during a rotation they differ until "+
				"the file is updated)", "peer", addr, "err", err)
			return "", stepGiveUp, err
		}
		return "", stepRetry, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Quack gateways answer every message with 200; the client reports
		// anything else only as "Failed to send message".
		stopDeadline()
		g.log.Warn("the serving gateway answered a relayed request with an unexpected status", "peer", addr, "status", resp.StatusCode)
		if fallback {
			return "", stepGiveUp, fmt.Errorf("the serving gateway answered HTTP %d", resp.StatusCode)
		}
		writeError(w, fmt.Sprintf("quackmux: the serving gateway answered HTTP %d%s", resp.StatusCode, mayHaveRun(b.settle() != 0)),
			wire.ExceptionConnection, false)
		return metrics.OutcomeRelayFailed, stepAnswered, nil
	}

	// The read buffer is the pool of forward. A small answer is read whole
	// before anything goes to the client, so that a peer that breaks it off
	// leaves an answer of the relay, not a cut-off one.
	rb := responseReaders.Get().(*bufio.Reader)
	rb.Reset(resp.Body)
	defer func() {
		rb.Reset(nil)
		responseReaders.Put(rb)
	}()
	n := 3
	if cl := resp.ContentLength; cl >= 0 && cl <= int64(rb.Size()) {
		n = int(cl)
	}
	head, perr := rb.Peek(n)
	// The start of the answer is in (or the answer broke off): from here on,
	// the attempt deadline cuts nothing off. One that ended the wait leaves
	// a broken answer.
	expired := !stopDeadline()
	if len(head) < n || (expired && fallback) {
		if r.Context().Err() != nil {
			return relayClientGone, stepAnswered, nil
		}
		if fallback {
			return "", stepGiveUp, fmt.Errorf("the serving gateway broke off its answer: %w", cmp.Or(perr, context.DeadlineExceeded))
		}
		g.log.Warn("the serving gateway broke off its answer to a relayed request", "peer", addr, "err", perr)
		writeError(w, "quackmux: the serving gateway broke off its answer; the request may have run", wire.ExceptionConnection, false)
		return metrics.OutcomeRelayFailed, stepAnswered, nil
	}
	outcome := metrics.OutcomeRelayed
	if msg, ok := notReadyAnswer(head, resp.ContentLength, resp.Header); ok {
		if p.buf != nil || b.settle() == 0 {
			// It did not run, and its body can go out (again).
			return "", stepRetry, errors.New(msg)
		}
		if fallback {
			return "", stepGiveUp, errors.New(msg)
		}
		// A streamed body went out: the answer (the request did not run)
		// goes to the client.
		outcome = metrics.OutcomeRelayFailed
	}

	h := w.Header()
	for k, vs := range resp.Header {
		if !hopHeaders[k] {
			h[k] = slices.Clone(vs)
		}
	}
	if resp.ContentLength >= 0 {
		h.Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}
	w.WriteHeader(http.StatusOK)
	if _, err := rb.WriteTo(w); err != nil {
		if r.Context().Err() == nil {
			g.log.Warn("relayed response stream broken", "peer", addr, "type", p.typ, "err", err)
		}
		// Never let the client see a cut-off body as a complete message.
		panic(http.ErrAbortHandler)
	}
	return outcome, stepAnswered, nil
}

// mayHaveRun completes the message of a failed relay.
func mayHaveRun(sent bool) string {
	if sent {
		return "; the request may have run"
	}
	return "; the request did not run"
}

// notReadyAnswer reports whether head, the start of an answer of
// contentLength bytes with header, is the whole answer of a gateway that did
// not serve the request, and returns its message. The marker is
// NotReadyHeader, which only the gateway sets; the message must also be an
// ERROR_RESPONSE that starts with notReadyPrefix, so that nothing but the
// gateway's own refusals (writeNotReady) is ever taken for one.
func notReadyAnswer(head []byte, contentLength int64, header http.Header) (string, bool) {
	if header.Get(NotReadyHeader) != "1" || messageType(head) != wire.TypeErrorResponse || contentLength != int64(len(head)) {
		return "", false
	}
	e, err := wire.DecodeErrorResponse(head)
	if err != nil || !strings.HasPrefix(e.Message, notReadyPrefix) {
		return "", false
	}
	return e.Message, true
}

// hopHeaders are not copied from the peer's answer (Content-Length is set
// from the answer's length). Nor is NotReadyHeader: it is meant for the
// relay, and a client has no use for it.
var hopHeaders = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Connection": true, "Transfer-Encoding": true,
	"Upgrade": true, "Te": true, "Trailer": true, "Content-Length": true, NotReadyHeader: true,
}

// relayRequest builds the request to the peer at addr.
func (g *Gateway) relayRequest(ctx context.Context, r *http.Request, addr string, p *relayPayload, b *relayBody) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, r.Method, g.relay.scheme+"://"+addr+r.URL.Path, nil)
	if err != nil {
		return nil, err
	}
	if p.size == 0 {
		b.Close() // nothing to send; the transport never sees it
	} else {
		req.Body = b
		req.ContentLength = p.size // -1: unknown, sent chunked
	}
	h := req.Header
	for k, vs := range r.Header {
		// The routing options (policy.Options reads them), never a relay
		// header of the client's.
		if strings.HasPrefix(k, policy.HeaderPrefix) && k != RelayHeader {
			h[k] = slices.Clone(vs)
		}
	}
	for _, k := range []string{"Origin", "Content-Type"} {
		if vs, ok := r.Header[k]; ok {
			h[k] = slices.Clone(vs)
		}
	}
	h.Set("User-Agent", "quackmux")
	h.Set(RelayHeader, signRelay(g.relayKey, g.now(), req.Method, req.URL.Path, r.RemoteAddr))
	if p.size != 0 && (p.buf == nil || p.size > relayExpectContinueBytes) {
		h.Set("Expect", "100-continue")
	}
	return req, nil
}
