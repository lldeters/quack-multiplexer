package config

import (
	"strings"
	"testing"
)

func TestCatalogWarnings(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider: {type: process}
profiles:
  default: {}
  lazy:
    initSQL: |
      LOAD iceberg;
      CREATE SECRET rest (TYPE iceberg, TOKEN 'x');
      ATTACH 'warehouse' AS lake (TYPE iceberg, URI 'https://catalog.example.com', SECRET rest);
  quoted:
    postStartSQL: "ATTACH 'w' AS lake (TYPE 'ICEBERG', READ_ONLY)"
  eager:
    initSQL: |
      CREATE SECRET glue (TYPE s3, PROVIDER credential_chain, CHAIN 'web_identity');
      ATTACH '111122223333' AS lake (
          TYPE iceberg, ENDPOINT_TYPE 'glue', SECRET glue,
          TABLE_RESOLUTION 'eager', READ_ONLY);
  mixed:
    initSQL: |
      ATTACH 'a' AS a (TYPE iceberg, TABLE_RESOLUTION 'eager');
      ATTACH 'b' AS b (TYPE iceberg);
  hardened:
    initSQL: "CREATE SECRET glue (TYPE s3, PROVIDER CREDENTIAL_CHAIN)"
    postStartSQL: "SET enable_external_access = false;"
  hardenedTo:
    initSQL: "CREATE SECRET glue (TYPE s3, PROVIDER credential_chain); SET GLOBAL enable_external_access TO 'false'"
  open:
    initSQL: "CREATE SECRET glue (TYPE s3, PROVIDER credential_chain)"
    postStartSQL: "SET enable_external_access = true; SET lock_configuration = true;"
  commented:
    initSQL: |
      -- ATTACH 'w' AS old (TYPE iceberg);
      CREATE SECRET glue (TYPE s3, PROVIDER credential_chain); -- not with enable_external_access = false
      ATTACH 'w' AS lake (TYPE iceberg, TABLE_RESOLUTION 'eager'); -- TYPE iceberg
`))
	if err != nil {
		t.Fatal(err)
	}
	warnings := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.lazy.initSQL attaches an Iceberg catalog without TABLE_RESOLUTION 'eager'",
		"profiles.quoted.postStartSQL attaches an Iceberg catalog without TABLE_RESOLUTION 'eager'",
		"profiles.mixed.initSQL attaches an Iceberg catalog",
		"profiles.hardened uses PROVIDER credential_chain and sets enable_external_access = false",
		"profiles.hardenedTo uses PROVIDER credential_chain",
	} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in:\n%s", want, warnings)
		}
	}
	for _, unwanted := range []string{"profiles.eager.", "profiles.open.", "profiles.default.", "profiles.lazy uses",
		"profiles.commented"} {
		if strings.Contains(warnings, unwanted) {
			t.Errorf("unexpected warning %q in:\n%s", unwanted, warnings)
		}
	}
	if n := strings.Count(warnings, "profiles.mixed.initSQL"); n != 1 {
		t.Errorf("profiles.mixed warned %d times, want once", n)
	}
}

func TestCatalogWarningsNotWithStatic(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider:
  type: static
  static:
    engines: [{name: shared, url: 'http://engine:9494', token: t, shareLevel: SERVER}]
profiles:
  default:
    initSQL: "ATTACH 'w' AS lake (TYPE iceberg)"
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	if strings.Contains(w, "Iceberg") {
		t.Errorf("catalog warning with the static provider:\n%s", w)
	}
	if !strings.Contains(w, "profiles.default.initSQL has no effect with provider.type static") {
		t.Errorf("no static warning:\n%s", w)
	}
}
