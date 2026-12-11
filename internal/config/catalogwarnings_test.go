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

func TestCatalogViewsWarnings(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider: {type: process}
profileDefaults:
  catalogViews: true
profiles:
  default: {}
  lazy:
    initSQL: "ATTACH 'w' AS lake (TYPE iceberg)"
  hardened:
    initSQL: |
      .read /usr/local/share/quackmux/authorize.sql
      SET GLOBAL quack_authorization_function = 'quackmux_authorize_listing';
    postStartSQL: "SET enable_external_access = false; SET lock_configuration = true;"
  lockedInit:
    initSQL: "SET lock_configuration = true"
  lockedSetting:
    settings: {lock_configuration: "true"}
  custom:
    initSQL: |
      CREATE MACRO my_auth(connection_id, sql) AS true;
      SET GLOBAL quack_authorization_function = 'my_auth';
  late:
    postStartSQL: ".read /usr/local/share/quackmux/authorize.sql"
  plain:
    catalogViews: false
    initSQL: "ATTACH 'w' AS lake (TYPE iceberg)"
`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Profiles["lazy"].CatalogViews || c.Profiles["plain"].CatalogViews {
		t.Fatalf("catalogViews not inherited from profileDefaults or not overridden: lazy %v, plain %v",
			c.Profiles["lazy"].CatalogViews, c.Profiles["plain"].CatalogViews)
	}
	warnings := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.lockedInit locks the configuration (lock_configuration) in settings or initSQL",
		"profiles.lockedSetting locks the configuration",
		"profiles.custom.initSQL sets quack_authorization_function = 'my_auth'",
		"profiles.late.postStartSQL sets the authorization function",
		"profiles.plain.initSQL attaches an Iceberg catalog without TABLE_RESOLUTION 'eager'",
		"set profiles.plain.catalogViews: true",
	} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in:\n%s", want, warnings)
		}
	}
	for _, unwanted := range []string{"profiles.lazy", "profiles.hardened"} {
		if strings.Contains(warnings, unwanted) {
			t.Errorf("unexpected warning %q in:\n%s", unwanted, warnings)
		}
	}
}

func TestCatalogViewsWithStatic(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider:
  type: static
  static:
    engines: [{name: shared, url: 'http://engine:9494', token: t, shareLevel: SERVER}]
profiles:
  default:
    catalogViews: true
`))
	if err != nil {
		t.Fatal(err)
	}
	w := strings.Join(c.Warnings(), "\n")
	if !strings.Contains(w, "profiles.default.catalogViews has no effect with provider.type static") {
		t.Errorf("no static warning for catalogViews:\n%s", w)
	}
}

// An authorization function in settings comes before the macros and the
// selection of catalog views in the init SQL (engine.RenderInitSQL): one
// that catalog views cannot extend keeps the engine from starting, unless the
// init SQL sets another one itself.
func TestCatalogViewsWarnsAboutAFunctionInSettings(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider: {type: process}
profileDefaults:
  catalogViews: true
profiles:
  default: {}
  custom:
    settings: {quack_authorization_function: my_func}
  upper:
    settings: {QUACK_AUTHORIZATION_FUNCTION: other_func}
  spaced:
    settings: {quack_authorization_function: " quackmux_authorize"}
  hardened:
    settings: {quack_authorization_function: quackmux_authorize_listing}
    initSQL: ".read /usr/local/share/quackmux/authorize.sql"
  views:
    settings: {quack_authorization_function: quackmux_authorize_views}
  none:
    settings: {quack_authorization_function: quack_nop_authorization}
  overridden:
    settings: {quack_authorization_function: my_func}
    initSQL: "SET GLOBAL quack_authorization_function = 'quackmux_authorize'"
  readsAuthorize:
    settings: {quack_authorization_function: my_func}
    initSQL: ".read /usr/local/share/quackmux/authorize.sql"
  plain:
    catalogViews: false
    settings: {quack_authorization_function: my_func}
`))
	if err != nil {
		t.Fatal(err)
	}
	warnings := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.custom.settings sets quack_authorization_function = 'my_func': catalogViews extends only " +
			"quackmux_authorize and quackmux_authorize_listing (images/engine/authorize.sql), so the engine does not start",
		"profiles.upper.settings sets quack_authorization_function = 'other_func'",
		// The engine compares the value byte for byte.
		"profiles.spaced.settings sets quack_authorization_function = ' quackmux_authorize'",
	} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in:\n%s", want, warnings)
		}
	}
	for _, unwanted := range []string{"profiles.default", "profiles.hardened", "profiles.views", "profiles.none",
		"profiles.overridden", "profiles.readsAuthorize", "profiles.plain"} {
		if strings.Contains(warnings, unwanted) {
			t.Errorf("unexpected warning %q in:\n%s", unwanted, warnings)
		}
	}
	if n := strings.Count(warnings, "quack_authorization_function"); n != 3 {
		t.Errorf("%d warnings about quack_authorization_function, want 3:\n%s", n, warnings)
	}
}

// QUACKMUX_INIT_SQL_FILE and QUACKMUX_POST_START_SQL_FILE are not part of
// the engine container contract, so the env of a profile (or of the engine
// container of its podTemplate) may set them. The engine image runs their SQL
// after the gateway has selected the authorization function with catalog
// views, and validate cannot read the files.
func TestCatalogViewsWarnsAboutSQLFilesInEnv(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider:
  type: kubernetes
  kubernetes: {namespace: quackmux}
profileDefaults:
  catalogViews: true
profiles:
  default: {}
  initFile:
    env:
      - {name: QUACKMUX_INIT_SQL_FILE, value: /etc/quackmux/sql/init.sql}
  postStartFile:
    env:
      - {name: QUACKMUX_POST_START_SQL_FILE, valueFrom: {configMapKeyRef: {name: engine-sql, key: path}}}
  both:
    env:
      - {name: QUACKMUX_INIT_SQL_FILE, value: /a.sql}
      - {name: QUACKMUX_POST_START_SQL_FILE, value: /b.sql}
  template:
    podTemplate:
      spec:
        containers:
          - name: engine
            env: [{name: QUACKMUX_INIT_SQL_FILE, value: /etc/quackmux/sql/init.sql}]
          - name: sidecar
            env: [{name: QUACKMUX_POST_START_SQL_FILE, value: /ignored.sql}]
  cleared:
    podTemplate:
      spec:
        containers:
          - name: engine
            env: [{name: QUACKMUX_INIT_SQL_FILE, value: /etc/quackmux/sql/init.sql}]
    env:
      - {name: QUACKMUX_INIT_SQL_FILE, value: ""}
  other:
    env:
      - {name: QUACKMUX_INIT_SQL, value: "SELECT 1"}
      - {name: quackmux_init_sql_file, value: /lower.sql}
  plain:
    catalogViews: false
    env:
      - {name: QUACKMUX_INIT_SQL_FILE, value: /etc/quackmux/sql/init.sql}
`))
	if err != nil {
		t.Fatal(err)
	}
	warnings := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.initFile.env sets QUACKMUX_INIT_SQL_FILE: with catalogViews the engine runs the SQL of that file " +
			"after the init SQL of the gateway",
		"profiles.postStartFile.env sets QUACKMUX_POST_START_SQL_FILE",
		"profiles.both.env sets QUACKMUX_INIT_SQL_FILE",
		"profiles.both.env sets QUACKMUX_POST_START_SQL_FILE",
		"profiles.template.podTemplate (container engine) sets QUACKMUX_INIT_SQL_FILE",
		"validate cannot read the file",
	} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in:\n%s", want, warnings)
		}
	}
	for _, unwanted := range []string{"profiles.default", "profiles.template.podTemplate (container engine) sets QUACKMUX_POST_START_SQL_FILE",
		"profiles.cleared", "profiles.other", "profiles.plain"} {
		if strings.Contains(warnings, unwanted) {
			t.Errorf("unexpected warning %q in:\n%s", unwanted, warnings)
		}
	}
	if n := strings.Count(warnings, "_SQL_FILE"); n != 5 {
		t.Errorf("%d warnings about SQL files, want 5:\n%s", n, warnings)
	}
}

// The process provider drops QUACKMUX_* variables of a profile and runs no
// engine image, so the files cannot take effect there.
func TestCatalogViewsSQLFilesNotWithProcess(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider: {type: process}
profiles:
  default:
    catalogViews: true
    env:
      - {name: QUACKMUX_INIT_SQL_FILE, value: /etc/quackmux/sql/init.sql}
`))
	if err != nil {
		t.Fatal(err)
	}
	if w := strings.Join(c.Warnings(), "\n"); strings.Contains(w, "QUACKMUX_INIT_SQL_FILE") {
		t.Errorf("warning about QUACKMUX_INIT_SQL_FILE with the process provider:\n%s", w)
	}
}
