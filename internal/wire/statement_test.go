package wire

import (
	"errors"
	"testing"
)

func TestDetachSQLQuotesTheName(t *testing.T) {
	for name, want := range map[string]string{
		"lake":       `DETACH DATABASE IF EXISTS "lake"`,
		`a"b`:        `DETACH DATABASE IF EXISTS "a""b"`,
		`x"; DROP y`: `DETACH DATABASE IF EXISTS "x""; DROP y"`,
		"":           `DETACH DATABASE IF EXISTS ""`,
	} {
		if got := DetachSQL(name); got != want {
			t.Errorf("DetachSQL(%q) = %s, want %s", name, got, want)
		}
	}
}

func TestDecodeStatementResult(t *testing.T) {
	r, err := DecodeStatementResult(EncodeSuccessResult(Hugeint{Lower: 7}))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Names) != 1 || r.Names[0] != "Success" || r.NeedsMoreFetch {
		t.Fatalf("got %+v", r)
	}
	// A result without columns, as an empty VARCHAR result encodes it.
	if r, err = DecodeStatementResult(VarcharResult{}.Encode()); err != nil || len(r.Names) != 0 {
		t.Fatalf("empty result: %+v, %v", r, err)
	}
	// Rows are not a statement result.
	rows := VarcharResult{Names: []string{"x"}, Columns: []VarcharColumn{{Values: []string{"a"}}}}.Encode()
	if _, err := DecodeStatementResult(rows); !errors.Is(err, ErrUnsupportedResult) {
		t.Fatalf("result with rows: %v", err)
	}
	// Columns without rows are fine, whatever their type.
	empty := VarcharResult{Names: []string{"x"}, Columns: []VarcharColumn{{}}}.Encode()
	if r, err = DecodeStatementResult(empty); err != nil || len(r.Names) != 1 {
		t.Fatalf("columns without rows: %+v, %v", r, err)
	}
	msg := EncodeSuccessResult(Hugeint{})
	for i := 1; i < len(msg); i++ {
		if _, err := DecodeStatementResult(msg[:i]); err == nil {
			t.Fatalf("a message cut after %d bytes decoded", i)
		}
	}
	if _, err := DecodeStatementResult(append(msg, 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
}
