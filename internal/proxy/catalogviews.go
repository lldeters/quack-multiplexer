package proxy

import (
	"bufio"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"quackmux/internal/engine"
	"quackmux/internal/session"
	"quackmux/internal/wire"
)

// The catalog watch follows the catalog queries of Quack clients on profiles
// with catalogViews: the PREPARE_REQUESTs with query uuid 0 that list the
// catalog (at ATTACH and after DDL). The engine rewrites only the table query
// it knows (engine.ClientTablesQuery). A client version that sends another
// text gets the old behaviour back: its ATTACH fails on tables it cannot
// bind. The watch counts the queries by kind and client version
// (quackmux_catalog_queries_total) and logs the first unknown query of each
// client version, so that such a version shows up before its users report
// the error.

// catalogWatchMaxVersions bounds the client versions that get a label of
// their own (the version is what the client says it is).
const catalogWatchMaxVersions = 32

// catalogWatchMaxBytes is how much of a PREPARE body the watch reads: the
// catalog queries are a few hundred bytes, and the query uuid follows the
// SQL text.
const catalogWatchMaxBytes = 3 << 10

// catalogWatchLogChars is how much of an unknown catalog query the log shows.
const catalogWatchLogChars = 300

// catalogWatch holds the client versions seen so far.
type catalogWatch struct {
	mu       sync.Mutex
	versions map[string]bool // versions with a label of their own
	logged   map[string]bool // labels whose unknown catalog query was logged
}

// Labels of the client version that are no version.
const (
	// catalogLabelNone: the client sent no version.
	catalogLabelNone = "none"
	// catalogLabelOther: beyond catalogWatchMaxVersions, or not a usable
	// label.
	catalogLabelOther = "other"
	// catalogLabelAdopted: a session this gateway adopted after a restart or
	// a handover. The connection id does not carry the client version, so
	// the gateway does not know it.
	catalogLabelAdopted = "adopted"
)

// sessionLabel returns the metric label for the client version of sess:
// catalogLabelAdopted for an adopted session without a version, label of its
// version otherwise.
func (c *catalogWatch) sessionLabel(sess *session.Session) string {
	if sess.Adopted && sess.ClientVersion == "" {
		return catalogLabelAdopted
	}
	return c.label(sess.ClientVersion)
}

// label returns the metric label for a client version: the version itself
// for the first catalogWatchMaxVersions versions that are short and
// printable, "other" for the rest and for a version that reads like one of
// the labels above, "none" for an empty one.
func (c *catalogWatch) label(version string) string {
	switch version {
	case "":
		return catalogLabelNone
	case catalogLabelNone, catalogLabelOther, catalogLabelAdopted:
		return catalogLabelOther
	}
	if len(version) > 32 || strings.IndexFunc(version, func(r rune) bool { return !unicode.IsPrint(r) || r == utf8.RuneError }) >= 0 {
		return catalogLabelOther
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.versions[version] {
		return version
	}
	if len(c.versions) >= catalogWatchMaxVersions {
		return catalogLabelOther
	}
	if c.versions == nil {
		c.versions = make(map[string]bool)
	}
	c.versions[version] = true
	return version
}

// firstUnknown reports whether label has no logged unknown query yet, and
// marks it as logged. Adopted sessions share one label: of them, only the
// first unknown query is logged.
func (c *catalogWatch) firstUnknown(label string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.logged[label] {
		return false
	}
	if c.logged == nil {
		c.logged = make(map[string]bool)
	}
	c.logged[label] = true
	return true
}

// watchCatalogQuery looks at a PREPARE_REQUEST of a session on a profile with
// catalogViews (hlen bytes of header, then the body, both still unread in
// br) and counts it if it is a catalog query.
func (g *Gateway) watchCatalogQuery(br *bufio.Reader, hlen int, sess *session.Session) {
	profile := sess.EngineKey.Profile
	if g.met == nil || !g.catalogViews[profile] {
		return
	}
	b, _ := br.Peek(min(hlen+catalogWatchMaxBytes, br.Size()))
	if len(b) <= hlen {
		return
	}
	body := b[hlen:]
	// A catalog query carries uuid 0; a longer text than the buffer holds is
	// none (the uuid follows the text).
	if uuid, err := wire.PrepareQueryUUID(body); err != nil || uuid != (wire.Hugeint{}) {
		return
	}
	sql, truncated, err := wire.PeekPrepareSQL(body, -1)
	if err != nil || truncated {
		return
	}
	kind := engine.ClassifyCatalogQuery(sql)
	if kind == "" {
		return
	}
	version := g.catalog.sessionLabel(sess)
	g.met.CatalogQueries.WithLabelValues(profile, kind, version).Inc()
	if kind == engine.CatalogQueryUnknown && g.catalog.firstUnknown(version) {
		text := engine.NormalizeCatalogQuery(strings.ToValidUTF8(sql, "?"))
		if mayHoldCredentials(text) {
			text = redactedSQL
		} else if r := []rune(text); len(r) > catalogWatchLogChars {
			text = string(r[:catalogWatchLogChars]) + "…"
		}
		g.log.Warn("catalogViews does not recognize the catalog query of this client version: its ATTACH fails "+
			"again on tables it cannot bind (Iceberg tables not loaded yet); the gateway logs this once per "+
			"client version", "profile", profile, "clientVersion", version, "user", sess.User, "session", sess.ID,
			"sql", text)
	}
}
