package upstream

import (
	"context"
	"errors"
	"fmt"

	"quackmux/internal/wire"
)

// The listings of an engine's connections and databases, and the DETACH of
// databases, run on a control connection of the gateway's own: the engine
// has no other way to tell what it holds.
const (
	// controlHeartbeatSeconds is the lease of a control connection. It is
	// closed right after the listing; should that fail, it expires (lazily,
	// like every lease of the Quack server).
	controlHeartbeatSeconds = 60
	// maxListedRows is the inline row budget of a listing. DuckDB v2.0.0
	// cannot list more than 2048 connections anyway (one vector).
	maxListedRows = 1 << 16
)

// ErrIncompleteListing reports a listing the engine did not answer in full.
var ErrIncompleteListing = errors.New("the engine did not answer a listing in full")

// Connections returns the ids of the connections an engine holds, its Quack
// connections with their lease expired but not yet collected included, and
// without the control connection it opens for the query (authenticated with
// the engine token) and closes again. An authorization function on the
// engine must let wire.ActiveConnectionsSQL through.
func (c *Client) Connections(ctx context.Context, endpoint, token string) ([]string, error) {
	var ids []string
	err := c.control(ctx, endpoint, token, func(self string) error {
		col, err := c.listing(ctx, endpoint, self, wire.ActiveConnectionsSQL, "connection_id")
		if err != nil {
			return err
		}
		ids = make([]string, 0, len(col))
		for _, id := range col {
			if id == "" {
				return errors.New("listing: a connection without an id")
			}
			if id != self {
				ids = append(ids, id)
			}
		}
		return nil
	})
	return ids, err
}

// Databases returns the names of the databases attached to an engine
// (wire.DatabasesSQL), on a control connection like Connections.
func (c *Client) Databases(ctx context.Context, endpoint, token string) ([]string, error) {
	var names []string
	err := c.control(ctx, endpoint, token, func(self string) error {
		col, err := c.listing(ctx, endpoint, self, wire.DatabasesSQL, "database_name")
		names = col
		return err
	})
	return names, err
}

// DetachDatabases detaches the named databases of an engine, one statement
// each (wire.DetachSQL), on a control connection like Connections. It stops
// at the first failure.
func (c *Client) DetachDatabases(ctx context.Context, endpoint, token string, names []string) error {
	return c.control(ctx, endpoint, token, func(self string) error {
		for _, name := range names {
			query := wire.PrepareRequest{SQL: wire.DetachSQL(name), InlineRows: wire.SomeIdx(1)}
			body, err := c.exchange(ctx, endpoint, query.Encode(wire.Header{ConnectionID: self}))
			if err != nil {
				return fmt.Errorf("detach %q: %w", name, err)
			}
			res, err := wire.DecodeStatementResult(body)
			if err != nil {
				return fmt.Errorf("detach %q: %w", name, err)
			}
			if res.NeedsMoreFetch {
				return fmt.Errorf("detach %q: the engine holds back the result", name)
			}
		}
		return nil
	})
}

// control opens a control connection to an engine (authenticated with the
// engine token), runs fn with its id and closes it again, also when fn fails
// or ctx is cancelled.
func (c *Client) control(ctx context.Context, endpoint, token string, fn func(self string) error) error {
	hello := wire.ConnectionRequest{
		AuthString: token, ClientPlatform: "quackmux",
		MinSupportedVersion: wire.ProtocolVersion, MaxSupportedVersion: wire.ProtocolVersion,
		HeartbeatTimeoutSeconds: controlHeartbeatSeconds,
	}.Encode(wire.Header{})
	body, err := c.exchange(ctx, endpoint, hello)
	if err != nil {
		return fmt.Errorf("control connection: %w", err)
	}
	h, cr, err := wire.DecodeConnectionResponse(body)
	self := h.ConnectionID
	if h.Type == wire.TypeConnectionResponse && self != "" {
		// The engine created the connection, even if the rest of its answer
		// cannot be decoded. Close it also after a cancelled ctx: it would
		// stay otherwise.
		defer func() { _ = c.Disconnect(context.WithoutCancel(ctx), endpoint, self) }()
	}
	if err != nil {
		return fmt.Errorf("control connection: undecodable engine response: %w", err)
	}
	if self == "" {
		return errors.New("control connection: the engine sent no connection id")
	}
	if cr.QuackVersion != wire.ProtocolVersion {
		return fmt.Errorf("control connection: the engine speaks Quack version %d", cr.QuackVersion)
	}
	return fn(self)
}

// listing runs a query with one VARCHAR column named column on the control
// connection self and returns its values, none of them NULL.
func (c *Client) listing(ctx context.Context, endpoint, self, sql, column string) ([]string, error) {
	query := wire.PrepareRequest{SQL: sql, InlineRows: wire.SomeIdx(maxListedRows)}
	body, err := c.exchange(ctx, endpoint, query.Encode(wire.Header{ConnectionID: self}))
	if err != nil {
		return nil, err
	}
	res, err := wire.DecodeVarcharResult(body)
	if err != nil {
		return nil, fmt.Errorf("listing: %w", err)
	}
	if res.NeedsMoreFetch {
		return nil, ErrIncompleteListing
	}
	if len(res.Columns) != 1 || res.Names[0] != column {
		return nil, fmt.Errorf("listing: unexpected columns %v", res.Names)
	}
	col := res.Columns[0]
	for i := range col.Values {
		if col.IsNull(i) {
			return nil, fmt.Errorf("listing: a NULL %s", column)
		}
	}
	return col.Values, nil
}

// exchange sends a control message with the control timeout and returns the
// answer; an ERROR_RESPONSE becomes an *EngineError.
func (c *Client) exchange(ctx context.Context, endpoint string, msg []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.controlTimeout)
	defer cancel()
	body, err := c.RoundTrip(ctx, endpoint, msg)
	if err != nil {
		return nil, err
	}
	h, _, err := wire.ParseHeader(body)
	if err != nil {
		return nil, fmt.Errorf("undecodable engine response: %w", err)
	}
	if h.Type == wire.TypeErrorResponse {
		e, err := wire.DecodeErrorResponse(body)
		if err != nil {
			return nil, fmt.Errorf("undecodable engine error: %w", err)
		}
		return nil, &EngineError{Response: e}
	}
	return body, nil
}
