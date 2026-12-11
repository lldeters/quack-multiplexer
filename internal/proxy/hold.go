package proxy

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"quackmux/internal/metrics"
	"quackmux/internal/session"
	"quackmux/internal/wire"
)

// With leader election, a replica that does not serve (a follower, a leader
// that is starting up, a leader that hands over to its successor) does not
// refuse Quack requests: it holds them until a replica serves, at most
// Options.HoldTimeout (ha.handoverTimeout), and then relays them there
// (Relay), or serves them itself once it does. So a client notices neither
// a handover nor a request that reached the wrong replica, only a delay.
//
// Two exceptions keep the hold short and the client's background threads
// unblocked: a HEARTBEAT and a DISCONNECT of a session that this process
// knows (it served it) are answered here at once, as the serving gateway
// would (handleRouted). A request with an id that no key opens is answered
// "Invalid connection id" here: every replica holds the same keys.
//
// Nothing is adopted while holding: a replica that does not serve must not
// attach engines (session.Manager.Peek).

// holdPoll is how often a held request checks whether a replica serves.
const holdPoll = 50 * time.Millisecond

// mayRelay reports whether a request that this replica cannot serve is held
// and relayed rather than refused: relaying is set up (leader election, a
// session key) and the request did not come through a relay already (hop
// limit 1; the relaying peer retries after a "not ready").
func (g *Gateway) mayRelay(r *http.Request) bool {
	return g.peer != nil && g.relay != nil && !IsRelayed(r)
}

// holdQuack handles a Quack request on a replica that does not serve (why
// says why not). It returns the message type and the outcome for
// quackmux_requests_total.
func (g *Gateway) holdQuack(w http.ResponseWriter, r *http.Request, why string, start time.Time) (wire.MessageType, string) {
	if why == ReasonNotLeader {
		g.warnNotLeader(r, true)
	}
	// Until the request is known to come from a session, or its whole
	// handshake is in, it must arrive within server.readHeaderTimeout, as
	// on the serving replica.
	if d := g.cfg.Server.ReadHeaderTimeout.Duration; d > 0 {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(d))
	}
	br := bufio.NewReaderSize(r.Body, g.readBufferSize())
	h, hlen, err := peekHeader(br)
	if err != nil {
		writeError(w, "Failed to deserialize: "+err.Error(), wire.ExceptionInvalidInput, false)
		return wire.TypeInvalid, "malformed"
	}
	if !h.Type.IsClientRequest() {
		writeError(w, "Unsupported message type for server", wire.ExceptionInvalidInput, false)
		return wire.TypeInvalid, "unsupported"
	}
	rq := RelayRequest{Peer: g.peer, Type: h.Type, Body: br, ContentLength: r.ContentLength}
	if h.Type == wire.TypeConnectionRequest {
		// The handshake is read whole before anything waits, so that an
		// unauthenticated client cannot park a request. It is small
		// (server.maxHandshakeBytes) and may be sent again.
		limit := int64(g.cfg.Server.MaxHandshakeBytes)
		body, err := io.ReadAll(io.LimitReader(br, limit+1))
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				writeError(w, "quackmux: the connection request did not arrive within server.readHeaderTimeout", wire.ExceptionInvalidInput, false)
			}
			return h.Type, "client_error"
		}
		if int64(len(body)) > limit {
			return h.Type, g.connectFailed(w, "malformed", "quackmux: connection request too large", wire.ExceptionInvalidInput)
		}
		rq.Message, rq.Body, rq.ContentLength = body, nil, int64(len(body))
		br = bufio.NewReader(bytes.NewReader(body))
	} else {
		user, sess, closed, err := g.sessions.Peek(h.ConnectionID)
		if err != nil {
			// Same text as the stock server for unknown connections.
			writeError(w, "Invalid connection id", wire.ExceptionInvalidInput, false)
			return h.Type, "invalid_connection"
		}
		if h.Type == wire.TypeHeartbeatRequest || h.Type == wire.TypeDisconnect {
			if closed != nil {
				writeError(w, closedMessage(closed), wire.ExceptionConnection, closed.MustInvalidate)
				return h.Type, "session_closed"
			}
			if sess != nil {
				return h.Type, g.answerLocally(w, sess, h.Type)
			}
		}
		rq.User = user
	}
	liftReadDeadline(w) // a session's request, or a whole handshake

	result, outcome := g.hold(w, r, why, start, rq, func() string {
		if h.Type == wire.TypeConnectionRequest {
			return g.handleConnect(w, r, br, h)
		}
		return g.handleRouted(w, r, br, h, hlen)
	})
	if g.met != nil {
		g.met.HoldSeconds.WithLabelValues(result).Observe(g.now().Sub(start).Seconds())
	}
	return h.Type, outcome
}

// hold waits until a replica serves: this one (then serve handles the
// request here) or another one (then the request is relayed there). It
// gives up when the hold timeout passes or mayHold says so, and answers
// "not ready". It returns the result for quackmux_hold_seconds and the
// outcome for quackmux_requests_total.
func (g *Gateway) hold(w http.ResponseWriter, r *http.Request, why string, start time.Time, rq RelayRequest,
	serve func() string) (result, outcome string) {
	deadline := start.Add(g.holdTimeout)
	rq.Deadline = deadline
	for {
		if ok, _ := g.ready(); ok {
			return "local", serve()
		}
		if _, ok := g.peer(); ok {
			break
		}
		left := deadline.Sub(g.now())
		if left <= 0 || !g.holding() {
			g.refuseHeld(w, why)
			return "timeout", metrics.OutcomeHeldTimeout
		}
		t := time.NewTimer(min(holdPoll, left))
		select {
		case <-r.Context().Done():
			t.Stop()
			return "client_gone", "client_gone"
		case <-t.C:
		}
	}
	outcome, err := g.Relay(w, r, rq)
	if err != nil {
		// Not sent: nothing ran and nothing was written. A buffered body may
		// have been read, so the request cannot be served here any more.
		g.log.Info("could not relay a request to the gateway that serves", "type", rq.Type.String(), "remote", r.RemoteAddr, "err", err)
		g.refuseHeld(w, why)
		return "timeout", metrics.OutcomeHeldTimeout
	}
	return "relayed", outcome
}

// holding reports whether requests may still be held (Options.MayHold).
func (g *Gateway) holding() bool {
	return g.mayHold == nil || g.mayHold()
}

// refuseHeld answers a held request for which no replica served in time.
// The request did not run; the client may send it again.
func (g *Gateway) refuseHeld(w http.ResponseWriter, why string) {
	writeError(w, notReadyPrefix+": "+why+"; no gateway served within ha.handoverTimeout", wire.ExceptionConnection, false)
}

// answerLocally answers a HEARTBEAT or a DISCONNECT of a session that this
// process knows, while it does not serve: the client's heartbeat thread and
// its DETACH (which waits 2s for the DISCONNECT) must not wait for a hold.
func (g *Gateway) answerLocally(w http.ResponseWriter, sess *session.Session, t wire.MessageType) string {
	if c, ok := sess.Begin(g.now(), t); !ok {
		writeError(w, closedMessage(c), wire.ExceptionConnection, c.MustInvalidate)
		return "session_closed"
	}
	defer sess.End(g.now(), t)
	if t == wire.TypeDisconnect {
		g.sessions.Close(sess.ID, "client disconnect", session.CloseMode{Disconnect: true, Force: true})
	}
	writeBody(w, wire.EncodeEmpty(wire.Header{Type: wire.TypeSuccessResponse}))
	return "ok_local"
}
