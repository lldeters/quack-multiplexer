package wire

import "strings"

// DatabasesSQL lists the databases attached to an engine. The gateway sends
// it on a control connection for profiles with resetOnIdle (package engine,
// reset.go): once when the engine is ready, as the baseline, and again when
// its last session ended. It selects nothing but names and contains none of
// the words the authorization macro of the engine image rejects, so a
// hardened engine lets it through.
const DatabasesSQL = "SELECT database_name FROM duckdb_databases()"

// DetachSQL returns the statement that detaches the database name, quoted as
// an identifier (DuckDB identifiers have no escape sequences: a double quote
// is written twice). IF EXISTS: a database that is gone already counts as
// detached.
func DetachSQL(name string) string {
	return `DETACH DATABASE IF EXISTS "` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// StatementResult is what the gateway reads from the PREPARE_RESPONSE of a
// statement without rows (DETACH answers with a BOOLEAN column "Success" and
// no rows).
type StatementResult struct {
	Names []string
	// NeedsMoreFetch is set when the engine holds back rows for FETCH.
	NeedsMoreFetch bool
}

// DecodeStatementResult decodes a complete PREPARE_RESPONSE without rows.
// Its columns may have any type without type info; a result with rows fails
// with ErrUnsupportedResult, like a type with type info.
func DecodeStatementResult(msg []byte) (*StatementResult, error) {
	h, n, err := ParseHeader(msg)
	if err != nil {
		return nil, err
	}
	if h.Type != TypePrepareResponse {
		return nil, malformed("expected PREPARE_RESPONSE, got %s", h.Type)
	}
	d := newDecoder(msg[n:])
	r := &StatementResult{}
	ncols := 0
	if ok, err := d.optionalField(1); err != nil {
		return nil, err
	} else if ok {
		if ncols, err = d.listCount(); err != nil {
			return nil, err
		}
		for i := 0; i < ncols; i++ {
			if err := d.simpleType(); err != nil {
				return nil, err
			}
		}
	}
	if ok, err := d.optionalField(2); err != nil {
		return nil, err
	} else if ok {
		cnt, err := d.listCount()
		if err != nil {
			return nil, err
		}
		for i := 0; i < cnt; i++ {
			s, err := d.str()
			if err != nil {
				return nil, err
			}
			r.Names = append(r.Names, s)
		}
	}
	if len(r.Names) != ncols {
		return nil, malformed("result with %d types but %d names", ncols, len(r.Names))
	}
	if r.NeedsMoreFetch, err = d.optBool(3); err != nil {
		return nil, err
	}
	if ok, err := d.optionalField(4); err != nil {
		return nil, err
	} else if ok {
		cnt, err := d.listCount()
		if err != nil {
			return nil, err
		}
		if cnt > 0 {
			return nil, unsupported("statement result with %d chunks", cnt)
		}
	}
	if err := d.expectField(5); err != nil {
		return nil, err
	}
	if _, err = d.hugeint(); err != nil {
		return nil, err
	}
	if err := d.endObject(); err != nil {
		return nil, err
	}
	if d.remaining() != 0 {
		return nil, malformed("%d unexpected trailing bytes after PREPARE_RESPONSE", d.remaining())
	}
	return r, nil
}

// simpleType reads a LogicalType without type info, of any id.
func (d *decoder) simpleType() error {
	if err := d.expectField(100); err != nil {
		return err
	}
	id, err := d.uint8Value()
	if err != nil {
		return err
	}
	if ok, err := d.optionalField(101); err != nil {
		return err
	} else if ok {
		return unsupported("type %d with type info", id)
	}
	return d.endObject()
}

// typeIDBoolean is LogicalTypeId::BOOLEAN (types.hpp).
const typeIDBoolean = 10

// EncodeSuccessResult encodes the PREPARE_RESPONSE of a statement such as
// DETACH: one BOOLEAN column "Success" and no rows (for fake engines).
func EncodeSuccessResult(queryUUID Hugeint) []byte {
	var e encoder
	Header{Type: TypePrepareResponse}.encodeTo(&e)
	e.field(1)
	e.uvarint(1)
	e.field(100)
	e.uvarint(typeIDBoolean)
	e.endObject()
	e.field(2)
	e.uvarint(1)
	e.str("Success")
	e.field(5)
	e.hugeint(queryUUID)
	e.endObject()
	return e.bytes()
}
