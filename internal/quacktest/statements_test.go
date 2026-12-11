package quacktest

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"quackmux/internal/wire"
)

func post(t *testing.T, s *Server, msg []byte) []byte {
	t.Helper()
	resp, err := http.Post(s.URL()+"/quack", wire.ContentType, bytes.NewReader(msg))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func connect(t *testing.T, s *Server) string {
	t.Helper()
	b := post(t, s, wire.ConnectionRequest{AuthString: s.Token, MinSupportedVersion: 3, MaxSupportedVersion: 3,
		HeartbeatTimeoutSeconds: 60}.Encode(wire.Header{}))
	h, _, err := wire.DecodeConnectionResponse(b)
	if err != nil {
		t.Fatal(err)
	}
	return h.ConnectionID
}

// errorText returns the message of an ERROR_RESPONSE ("" for other answers).
func errorText(t *testing.T, b []byte) string {
	t.Helper()
	h, _, err := wire.ParseHeader(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.Type != wire.TypeErrorResponse {
		return ""
	}
	e, err := wire.DecodeErrorResponse(b)
	if err != nil {
		t.Fatal(err)
	}
	return e.Message
}

// The fake engine answers like the Quack server of DuckDB v2.0.0 did in the
// probes the query time limit is based on: a STREAM is fetched batch by
// batch up to the terminal answer, a CANCEL for another query is refused,
// one for the running query interrupts the requests that wait for it.
func TestStatements(t *testing.T) {
	s := NewServer("tok")
	defer s.Close()
	c := connect(t, s)
	prepare := func(sql string, u wire.Hugeint) []byte {
		return post(t, s, wire.PrepareRequest{SQL: sql, QueryUUID: u}.Encode(wire.Header{ConnectionID: c}))
	}
	fetch := func(u wire.Hugeint, i uint64) []byte {
		return post(t, s, wire.FetchRequest{QueryUUID: u, BatchIndex: i}.Encode(wire.Header{ConnectionID: c}))
	}
	q1 := wire.Hugeint{Upper: 1, Lower: 1}
	if b := prepare("STREAM 2 10", q1); !bytes.Contains(b, []byte{0x03, 0x00, 0x01}) {
		t.Fatalf("STREAM answer %x does not say needs_more_fetch", b)
	}
	for i, want := range []bool{false, false, true} {
		f, err := wire.DecodeFetchResponseHead(fetch(q1, uint64(i+1)))
		if err != nil || f.Terminal() != want {
			t.Fatalf("FETCH %d: %+v, %v, want terminal %v", i+1, f, err, want)
		}
	}
	if msg := errorText(t, fetch(wire.Hugeint{Upper: 9}, 1)); msg != MsgResultClosed {
		t.Fatalf("FETCH of another query: %q", msg)
	}
	if msg := errorText(t, fetch(q1, 0)); msg != MsgNoBatchIndex {
		t.Fatalf("FETCH of batch 0: %q", msg)
	}

	q2 := wire.Hugeint{Upper: 2, Lower: 2}
	prepare("STREAM 3 60000", q2)
	waiting := make(chan []byte, 1)
	go func() { waiting <- fetch(q2, 1) }()
	if msg := errorText(t, post(t, s, wire.EncodeCancel(c, q1))); !strings.HasPrefix(msg, "Attempted to cancel a different query") {
		t.Fatalf("CANCEL of the previous query: %q", msg)
	}
	time.Sleep(50 * time.Millisecond)
	if msg := errorText(t, post(t, s, wire.EncodeCancel(c, q2))); msg != "" {
		t.Fatalf("CANCEL of the running query: %q", msg)
	}
	select {
	case b := <-waiting:
		if msg := errorText(t, b); msg != MsgCancelled {
			t.Fatalf("waiting FETCH answered %q", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting FETCH was not interrupted")
	}
	if msg := errorText(t, fetch(q2, 2)); msg != MsgCancelled {
		t.Fatalf("FETCH after the cancel: %q", msg)
	}
	// An idle wildcard CANCEL succeeds, the next query runs.
	if msg := errorText(t, post(t, s, wire.EncodeCancel(c, wire.Hugeint{}))); msg != "" {
		t.Fatalf("wildcard CANCEL: %q", msg)
	}
	if msg := errorText(t, prepare("SELECT 1", wire.Hugeint{Upper: 3})); msg != "" {
		t.Fatalf("next query: %q", msg)
	}
	var cancels []wire.Hugeint
	for _, r := range s.Received() {
		if r.Type == wire.TypeCancelRequest {
			cancels = append(cancels, r.QueryUUID)
		}
	}
	if len(cancels) != 3 || cancels[0] != q1 || cancels[1] != q2 || !cancels[2].IsZero() {
		t.Fatalf("recorded cancels %v", cancels)
	}
}

// With Supersede, a PREPARE interrupts the statement before it.
func TestSupersede(t *testing.T) {
	s := NewServer("tok")
	defer s.Close()
	s.Supersede = true
	c := connect(t, s)
	first := make(chan []byte, 1)
	go func() {
		first <- post(t, s, wire.PrepareRequest{SQL: "SLEEP 60000", QueryUUID: wire.Hugeint{Lower: 1}}.Encode(wire.Header{ConnectionID: c}))
	}()
	time.Sleep(50 * time.Millisecond)
	post(t, s, wire.PrepareRequest{SQL: "SELECT 1", QueryUUID: wire.Hugeint{Lower: 2}}.Encode(wire.Header{ConnectionID: c}))
	select {
	case b := <-first:
		if msg := errorText(t, b); msg != MsgSuperseded {
			t.Fatalf("superseded query answered %q", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the first query was not superseded")
	}
}

// Like the Quack server, DISCONNECT removes the connection at once but lets
// the requests of it that are in flight finish: their statement runs on and
// is interrupted only when the last of them returns. Without a request in
// flight it is interrupted at once.
func TestDisconnectWithARequestInFlight(t *testing.T) {
	s := NewServer("tok")
	defer s.Close()
	c := connect(t, s)
	s.mu.Lock()
	cn := s.conns[c]
	s.mu.Unlock()
	q1 := wire.Hugeint{Upper: 1, Lower: 1}
	start := time.Now()
	answer := make(chan []byte, 1)
	go func() {
		answer <- post(t, s, wire.PrepareRequest{SQL: "SLEEP 300", QueryUUID: q1}.Encode(wire.Header{ConnectionID: c}))
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s.mu.Lock()
		running := cn.inFlight == 1 && cn.stmt != nil
		s.mu.Unlock()
		if running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the PREPARE did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if msg := errorText(t, post(t, s, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: c}))); msg != "" {
		t.Fatalf("DISCONNECT: %q", msg)
	}
	if msg := errorText(t, post(t, s, wire.EncodeCancel(c, q1))); msg != "Invalid connection id" {
		t.Fatalf("CANCEL after the DISCONNECT: %q", msg)
	}
	var b []byte
	select {
	case b = <-answer:
	case <-time.After(10 * time.Second):
		t.Fatal("the PREPARE did not finish")
	}
	if msg := errorText(t, b); msg != "" {
		t.Fatalf("the PREPARE in flight across the DISCONNECT answered %q", msg)
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("the PREPARE answered after %s, before its statement was over", d)
	}
	s.mu.Lock()
	aborted, reason := cn.stmt.aborted, cn.stmt.reason
	s.mu.Unlock()
	if !aborted || reason != msgDisconnected {
		t.Fatalf("after the last request the statement is aborted=%v (%q)", aborted, reason)
	}

	c2 := connect(t, s)
	s.mu.Lock()
	cn2 := s.conns[c2]
	s.mu.Unlock()
	post(t, s, wire.PrepareRequest{SQL: "STREAM 3 60000", QueryUUID: q1}.Encode(wire.Header{ConnectionID: c2}))
	post(t, s, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: c2}))
	s.mu.Lock()
	aborted = cn2.stmt.aborted
	s.mu.Unlock()
	if !aborted {
		t.Fatal("a DISCONNECT without a request in flight left the statement running")
	}
}

// A SEND_DATA of an UPLOAD statement waits until the statement consumed its
// batch; a CANCEL interrupts it.
func TestUploadStatement(t *testing.T) {
	s := NewServer("tok")
	defer s.Close()
	c := connect(t, s)
	u := wire.Hugeint{Upper: 2, Lower: 2}
	send := wire.EncodeEmpty(wire.Header{Type: wire.TypeSendDataRequest, ConnectionID: c})
	post(t, s, wire.PrepareRequest{SQL: "UPLOAD 200", QueryUUID: u}.Encode(wire.Header{ConnectionID: c}))
	start := time.Now()
	if msg := errorText(t, post(t, s, send)); msg != "" || time.Since(start) < 200*time.Millisecond {
		t.Fatalf("SEND_DATA answered %q after %s, want success after the batch was consumed", msg, time.Since(start))
	}
	post(t, s, wire.PrepareRequest{SQL: "UPLOAD 60000", QueryUUID: u}.Encode(wire.Header{ConnectionID: c}))
	answer := make(chan []byte, 1)
	go func() { answer <- post(t, s, send) }()
	time.Sleep(100 * time.Millisecond)
	post(t, s, wire.EncodeCancel(c, u))
	select {
	case b := <-answer:
		if msg := errorText(t, b); msg != MsgCancelled {
			t.Fatalf("SEND_DATA of a cancelled upload answered %q", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the CANCEL did not interrupt the SEND_DATA")
	}
}

// waitFor polls cond until it holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Handling, HasStatement and Arriving show a request while the engine still
// has it, which CountType does not: a PREPARE that waits out PrepareDelay is
// handled but not the statement yet, one that runs is both, and a request
// whose body is held back arrives until its last byte does.
func TestRequestsInProgress(t *testing.T) {
	s := NewServer("tok")
	defer s.Close()
	c := connect(t, s)
	u := wire.Hugeint{Upper: 3, Lower: 3}
	s.PrepareDelay = 300 * time.Millisecond
	answer := make(chan []byte, 1)
	go func() {
		answer <- post(t, s, wire.PrepareRequest{SQL: "SLEEP 60000", QueryUUID: u}.Encode(wire.Header{ConnectionID: c}))
	}()
	waitFor(t, "the PREPARE handled", func() bool { return s.Handling(wire.TypePrepareRequest) == 1 })
	if s.HasStatement(u) {
		t.Fatal("a PREPARE within PrepareDelay is the statement already")
	}
	waitFor(t, "the PREPARE as the statement", func() bool { return s.HasStatement(u) })
	if n := s.CountType(wire.TypePrepareRequest); n != 0 {
		t.Fatalf("CountType counts %d PREPAREs while the only one runs", n)
	}
	if msg := errorText(t, post(t, s, wire.EncodeCancel(c, u))); msg != "" {
		t.Fatalf("CANCEL refused: %s", msg)
	}
	if msg := errorText(t, <-answer); msg != MsgCancelled {
		t.Fatalf("the cancelled PREPARE answered %q", msg)
	}
	if s.Handling(wire.TypePrepareRequest) != 0 || s.HasStatement(u) || s.CountType(wire.TypePrepareRequest) != 1 {
		t.Fatalf("after the answer: handling %d, statement %v, counted %d; want 0, false, 1",
			s.Handling(wire.TypePrepareRequest), s.HasStatement(u), s.CountType(wire.TypePrepareRequest))
	}

	msg := wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: c})
	pr, pw := io.Pipe()
	req, err := http.NewRequest(http.MethodPost, s.URL()+"/quack", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = int64(len(msg))
	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		done <- err
	}()
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		_, _ = pw.Write(msg[:len(msg)-1])
	}()
	waitFor(t, "the request arriving", func() bool { return s.Arriving() == 1 })
	<-wrote
	if n := s.Handling(wire.TypeHeartbeatRequest); n != 0 {
		t.Fatalf("%d HEARTBEATs handled before the body arrived", n)
	}
	_, _ = pw.Write(msg[len(msg)-1:])
	_ = pw.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.Arriving(); n != 0 {
		t.Fatalf("%d requests arriving after the answer", n)
	}
	if n := s.CountType(wire.TypeHeartbeatRequest); n != 1 {
		t.Fatalf("%d HEARTBEATs handled, want 1", n)
	}
}
