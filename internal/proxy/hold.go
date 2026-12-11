package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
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
// Two exceptions keep the client's background threads unblocked: a
// HEARTBEAT and a DISCONNECT of a session that this process knows (it served
// it) are answered here at once, as the serving gateway would
// (handleRouted), while no other replica serves. Once one does, they are
// relayed there like every other request: it may have adopted the session
// (a request of it was relayed there before), and only its copy of the
// session can close; a relayed DISCONNECT that it answered with success
// closes the copy here without a second DISCONNECT to the engine. If the
// relay does not get through within localAnswerAfter of the request's
// arrival (finding the replica that serves included), or fails, they are
// answered here after all. A DISCONNECT is always answered here while the
// query time limit may still have to cancel a query of the session that
// this process forwards: the replica that serves does not know the query and
// would send the engine its DISCONNECT at once, after which the engine lets
// the query finish and no CANCEL reaches it; here the DISCONNECT waits for
// the limit (queryLimits.sessionClosed). For the same reason, while a
// DISCONNECT goes to the replica that serves, requests of the session that
// this process admitted before it stopped serving do not begin to be
// forwarded: they wait, and are refused if the session closed
// (queryLimits.relayDisconnect). A request with an id that no key
// opens is answered "Invalid connection id" here: every replica holds the
// same keys.
//
// Nothing is adopted while holding: a replica that does not serve must not
// attach engines (session.Manager.Peek).

// holdPoll is how often a held request checks whether a replica serves.
const holdPoll = 50 * time.Millisecond

// localAnswerAfter bounds how long a HEARTBEAT or a DISCONNECT of a session
// that this process knows tries to reach the replica that serves (the
// lookup of that replica and every relay attempt) before it is answered
// here: the client's DETACH waits only 2s for its DISCONNECT.
const localAnswerAfter = time.Second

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
	rq := RelayRequest{Peer: g.peer, Type: h.Type, Body: br, ContentLength: r.ContentLength, Deadline: start.Add(g.holdTimeout)}
	// own is a session of this process whose HEARTBEAT or DISCONNECT is
	// relayed, and answered here if that does not get through in time.
	var own *session.Session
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
				if h.Type == wire.TypeDisconnect && g.limits != nil {
					local, done := g.limits.relayDisconnect(sess)
					if local {
						return h.Type, g.answerLocally(w, sess, h.Type)
					}
					// Requests of the session wait until this DISCONNECT is
					// over here, and the copy of the session closed if it went
					// through.
					defer done()
				}
				by := start.Add(min(g.holdTimeout, localAnswerAfter))
				if _, serving := g.peerBy(r, by); !serving {
					return h.Type, g.answerLocally(w, sess, h.Type)
				}
				own = sess
				rq.Deadline, rq.AttemptDeadline, rq.FallbackOnFailure = by, by, true
			}
		}
		rq.User = user
	}
	liftReadDeadline(w) // a session's request, or a whole handshake

	serve := func(msg []byte) string {
		in := br
		if msg != nil {
			// Relay read the body into memory before this replica began to
			// serve.
			in = bufio.NewReaderSize(bytes.NewReader(msg), g.readBufferSize())
		}
		if h.Type == wire.TypeConnectionRequest {
			return g.handleConnect(w, r, in, h)
		}
		return g.handleRouted(w, r, in, h, hlen)
	}
	var fallback func() string
	var answer *answerRecorder
	out := w
	if own != nil {
		fallback = func() string { return g.answerLocally(w, own, h.Type) }
		if h.Type == wire.TypeDisconnect {
			answer = &answerRecorder{ResponseWriter: w}
			out = answer
		}
	}
	result, outcome := g.hold(out, r, why, rq, serve, fallback)
	if answer != nil && result == "relayed" {
		g.closeRelayedDisconnect(own, answer.messageType())
	}
	if h.Type == wire.TypeConnectionRequest && (result == "timeout" || result == metrics.OutcomeRelayFailed) && g.met != nil {
		// Like a handshake that handleConnect refuses because this gateway
		// may no longer start engines: nothing was opened, try again.
		g.met.ConnectFailures.WithLabelValues("not_ready").Inc()
	}
	if g.met != nil {
		g.met.HoldSeconds.WithLabelValues(result).Observe(g.now().Sub(start).Seconds())
	}
	return h.Type, outcome
}

// hold waits until a replica serves: this one (then serve handles the
// request here) or another one (then the request is relayed there). Until
// rq.Deadline it waits for one, and the relay retries; a request that is in
// the relay when this replica begins to serve is served here (serve gets
// the message, if the relay read it into memory). It gives up when the
// deadline passes or mayHold says so: fallback, if set, answers the request
// then, and otherwise it is refused (refuseHeld; refuseRelayFailed when
// relaying failed for another reason). It returns the result for
// quackmux_hold_seconds and the outcome for quackmux_requests_total.
func (g *Gateway) hold(w http.ResponseWriter, r *http.Request, why string, rq RelayRequest,
	serve func(msg []byte) string, fallback func() string) (result, outcome string) {
	for {
		if ok, _ := g.ready(); ok {
			return "local", serve(nil)
		}
		if _, ok := g.peerBy(r, rq.Deadline); ok {
			break
		}
		left := rq.Deadline.Sub(g.now())
		if left <= 0 || !g.holding() {
			if fallback != nil {
				return "local", fallback()
			}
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
	rq.Local = func() bool { ok, _ := g.ready(); return ok }
	rq.Hold = g.holding
	outcome, err := g.Relay(w, r, rq)
	if err == nil {
		return "relayed", outcome
	}
	if msg, ok := serveHere(err); ok {
		return "local", serve(msg)
	}
	// Not sent: nothing ran (an own session's HEARTBEAT or DISCONNECT may
	// have run on the peer, which fallback allows) and nothing was written.
	// A buffered body may have been read: from here on, only the answer of
	// this replica is left.
	g.log.Info("could not relay a request to the gateway that serves", "type", rq.Type.String(), "remote", r.RemoteAddr, "err", err)
	if fallback != nil {
		return "local", fallback()
	}
	if errors.Is(err, errRelayDeadline) || errors.Is(err, errRelayStopped) {
		g.refuseHeld(w, why)
		return "timeout", metrics.OutcomeHeldTimeout
	}
	g.refuseRelayFailed(w, why, err)
	return metrics.OutcomeRelayFailed, metrics.OutcomeRelayFailed
}

// peerBy asks Options.Peer whether another replica serves, waiting for a
// lookup at most until by and while the client waits. A lookup that does not
// complete in time counts as no replica.
func (g *Gateway) peerBy(r *http.Request, by time.Time) (string, bool) {
	ctx, cancel := context.WithDeadline(r.Context(), by)
	defer cancel()
	return g.peer(ctx)
}

// holding reports whether requests may still be held (Options.MayHold).
func (g *Gateway) holding() bool {
	return g.mayHold == nil || g.mayHold()
}

// refuseHeld answers a held request for which no replica served in time.
// The request did not run; the client may send it again.
func (g *Gateway) refuseHeld(w http.ResponseWriter, why string) {
	writeNotReady(w, notReadyPrefix+": "+why+"; no gateway served within ha.handoverTimeout")
}

// refuseRelayFailed answers a held request that could not be relayed to the
// replica that serves for another reason than time (a peer certificate that
// does not match, the shutdown). The request did not run; the client may
// send it again.
func (g *Gateway) refuseRelayFailed(w http.ResponseWriter, why string, err error) {
	writeNotReady(w, notReadyPrefix+": "+why+"; relaying the request to the gateway that serves failed ("+
		strings.TrimPrefix(err.Error(), ErrRelayNotSent.Error()+": ")+"); the request did not run, try again")
}

// closeRelayedDisconnect closes this process's copy of a session whose
// DISCONNECT went to the replica that serves. If that replica answered with
// success, it closed the session and its engine connection (it adopted it):
// the copy here closes without a second DISCONNECT to the engine. Otherwise
// (an error, or no complete answer) the copy closes as a local answer would
// close it, with the DISCONNECT, which frees the engine connection.
func (g *Gateway) closeRelayedDisconnect(sess *session.Session, answer wire.MessageType) {
	if answer == wire.TypeSuccessResponse {
		g.sessions.ClosedByClient(sess)
		return
	}
	g.sessions.Close(sess.ID, "client disconnect", session.CloseMode{Disconnect: true, Force: true})
}

// answerRecorder notes the message type an answer starts with (the answer
// of the replica that serves to a relayed DISCONNECT).
type answerRecorder struct {
	http.ResponseWriter
	head [3]byte
	n    int
}

func (a *answerRecorder) Write(p []byte) (int, error) {
	if a.n < len(a.head) {
		a.n += copy(a.head[a.n:], p)
	}
	return a.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the server's ResponseWriter.
func (a *answerRecorder) Unwrap() http.ResponseWriter { return a.ResponseWriter }

func (a *answerRecorder) messageType() wire.MessageType {
	if a.n < len(a.head) {
		return wire.TypeInvalid
	}
	return messageType(a.head[:])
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
