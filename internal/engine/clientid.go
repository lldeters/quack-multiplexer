package engine

import "strings"

// Loop protection. A session can make its engine attach a Quack server
// (ATTACH 'quack:…', quack_query). If that server is a quackmux gateway, the
// connection lands on an engine again, often on the same one: the engine
// then holds a session to itself, stays busy until session.idleTimeout
// closes that session, and lists its tables twice. Providers that launch engines therefore set EnvQuackClientID to
// ClientID(id), and the gateway refuses connections whose client_id starts
// with ClientIDPrefix.
const (
	// EnvQuackClientID is read by DuckDB's quack extension when it loads:
	// the client_id the engine sends to Quack servers when ATTACH or
	// quack_query names none (setting quack_default_client_id). Unlike the
	// other variables the gateway sets, the image's entrypoint does not read
	// it: any DuckDB 2.0 engine honours it. An ATTACH with CLIENT_ID '…'
	// sends another id, the way out for intended connections to a gateway.
	EnvQuackClientID = "QUACK_CLIENT_ID"

	// ClientIDPrefix starts the client_id of every quackmux engine.
	ClientIDPrefix = "quackmux-engine:"
)

// ClientID returns the client_id of the engine with the given id.
func ClientID(engineID string) string { return ClientIDPrefix + engineID }

// EngineOfClientID reports whether a client_id marks a quackmux engine and
// returns the engine id it names (which may be empty or belong to another
// gateway).
func EngineOfClientID(clientID string) (string, bool) {
	return strings.CutPrefix(clientID, ClientIDPrefix)
}
