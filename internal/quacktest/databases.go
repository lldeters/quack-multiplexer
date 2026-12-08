package quacktest

import (
	"slices"
	"strings"
	"time"

	"quackmux/internal/wire"
)

// DefaultDatabases are the databases a fresh fake engine lists, like
// duckdb_databases() of an engine without a database file.
var DefaultDatabases = []string{"memory", "system", "temp"}

// detachPrefix starts every statement of wire.DetachSQL.
const detachPrefix = `DETACH DATABASE IF EXISTS "`

// databases answers the gateway's listing of the engine's databases
// (wire.DatabasesSQL) and its DETACH statements (wire.DetachSQL). It reports
// false for every other message.
func (s *Server) databases(h wire.Header, body []byte, rec *Received) ([]byte, bool) {
	if h.Type != wire.TypePrepareRequest {
		return nil, false
	}
	p, err := wire.DecodePrepareRequestBody(body)
	if err != nil {
		return nil, false
	}
	if p.SQL == wire.DatabasesSQL || strings.HasPrefix(p.SQL, detachPrefix) {
		s.mu.Lock()
		delay := s.PrepareDelay
		s.mu.Unlock()
		time.Sleep(delay) // like every query of the fake engine
	}
	switch {
	case p.SQL == wire.DatabasesSQL:
		rec.SQL = p.SQL
		s.mu.Lock()
		reject := s.databasesError
		names := slices.Clone(s.dbs)
		s.mu.Unlock()
		if reject != "" {
			return errorResponse("%s", reject), true
		}
		return wire.VarcharResult{
			Names:     []string{"database_name"},
			Columns:   []wire.VarcharColumn{{Values: names}},
			QueryUUID: p.QueryUUID,
		}.Encode(), true
	case strings.HasPrefix(p.SQL, detachPrefix) && strings.HasSuffix(p.SQL, `"`):
		rec.SQL = p.SQL
		name := strings.ReplaceAll(p.SQL[len(detachPrefix):len(p.SQL)-1], `""`, `"`)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.detachError != "" {
			return errorResponse("%s", s.detachError), true
		}
		if !s.detachIgnored {
			s.dbs = slices.DeleteFunc(s.dbs, func(n string) bool { return n == name })
		}
		return wire.EncodeSuccessResult(p.QueryUUID), true
	}
	return nil, false
}

// Databases returns the databases the fake engine lists.
func (s *Server) Databases() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.dbs)
}

// SetDatabases replaces the databases the fake engine lists, as if sessions
// had attached or detached databases.
func (s *Server) SetDatabases(names ...string) {
	s.mu.Lock()
	s.dbs = slices.Clone(names)
	s.mu.Unlock()
}

// AttachDatabase adds a database, as an ATTACH of a session would.
func (s *Server) AttachDatabase(name string) {
	s.mu.Lock()
	if !slices.Contains(s.dbs, name) {
		s.dbs = append(s.dbs, name)
	}
	s.mu.Unlock()
}

// SetDatabasesError makes the listing of the databases fail with msg, like
// an authorization function that rejects it; "" restores the answer.
func (s *Server) SetDatabasesError(msg string) {
	s.mu.Lock()
	s.databasesError = msg
	s.mu.Unlock()
}

// SetDetachError makes every DETACH fail with msg; "" lets them succeed.
func (s *Server) SetDetachError(msg string) {
	s.mu.Lock()
	s.detachError = msg
	s.mu.Unlock()
}

// SetDetachIgnored makes DETACH succeed without detaching anything.
func (s *Server) SetDetachIgnored(ignored bool) {
	s.mu.Lock()
	s.detachIgnored = ignored
	s.mu.Unlock()
}

// SetPrepareDelay sets PrepareDelay while the fake engine serves requests.
func (s *Server) SetPrepareDelay(d time.Duration) {
	s.mu.Lock()
	s.PrepareDelay = d
	s.mu.Unlock()
}
