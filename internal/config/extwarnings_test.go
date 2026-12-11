package config

import (
	"strings"
	"testing"
)

func TestExtensionWarnings(t *testing.T) {
	c, err := Parse([]byte(`
auth: {mode: none}
provider: {type: kubernetes}
profiles:
  default: {}
  plain:
    initSQL: |
      CREATE SECRET (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'eu-central-1');
      LOAD httpfs; LOAD parquet; INSTALL json;
      SELECT * FROM 's3://bucket/x.parquet' LIMIT 0;
  lake:
    initSQL: |
      CREATE OR REPLACE SECRET s (TYPE s3, PROVIDER CREDENTIAL_CHAIN, REGION 'eu-central-1');
      ATTACH IF NOT EXISTS '111122223333' AS lake (TYPE iceberg, ENDPOINT_TYPE glue, TABLE_RESOLUTION 'eager');
  loaded:
    image: ghcr.io/example/duckdb-engine:2.0.0
    initSQL: "load spatial;\nFORCE INSTALL 'postgres'"
  postStart:
    postStartSQL: "ATTACH 'ducklake:metadata.ducklake' AS dl"
  commented:
    initSQL: |
      -- LOAD spatial;
      -- ATTACH 'w' AS lake (TYPE iceberg);
      SELECT 1;
  custom:
    image: registry.example.com/quackmux/duckdb-engine:2.0.0-lake
    initSQL: "ATTACH 'w' AS lake (TYPE iceberg, TABLE_RESOLUTION 'eager')"
  templated:
    podTemplate:
      spec:
        containers:
        - name: engine
          image: registry.example.com/lake-engine:1
    initSQL: "LOAD iceberg"
  templatedStock:
    podTemplate:
      spec:
        containers:
        - name: sidecar
          image: registry.example.com/lake-engine:1
    initSQL: "LOAD iceberg"
`))
	if err != nil {
		t.Fatal(err)
	}
	warnings := strings.Join(c.Warnings(), "\n")
	for _, want := range []string{
		"profiles.lake: its SQL needs the extensions iceberg, avro, aws, which the stock engine image " +
			DefaultEngineImage + " does not contain",
		`use an image built with DUCKDB_EXTENSIONS="quack httpfs iceberg avro aws"`,
		"profiles.loaded: its SQL needs the extensions spatial, postgres_scanner, which the stock engine image " +
			"ghcr.io/example/duckdb-engine:2.0.0 does not contain",
		"profiles.postStart: its SQL needs the extensions ducklake,",
		"profiles.templatedStock: its SQL needs the extensions iceberg, avro,",
	} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in:\n%s", want, warnings)
		}
	}
	for _, unwanted := range []string{"profiles.default:", "profiles.plain:", "profiles.commented:",
		"profiles.custom:", "profiles.templated:"} {
		if strings.Contains(warnings, unwanted) {
			t.Errorf("unexpected warning %q in:\n%s", unwanted, warnings)
		}
	}
}

func TestExtensionWarningsOnlyForKubernetes(t *testing.T) {
	for _, provider := range []string{"process", "static"} {
		cfg := "auth: {mode: none}\nprovider: {type: " + provider + "}\nprofiles: {default: {initSQL: \"LOAD iceberg\"}}\n"
		if provider == "static" {
			cfg = "auth: {mode: none}\nprovider:\n  type: static\n  static:\n    engines:\n" +
				"    - {name: e, url: 'http://127.0.0.1:9494', shareLevel: SERVER, profile: default, token: t}\n" +
				"profiles: {default: {initSQL: \"LOAD iceberg\"}}\n"
		}
		c, err := Parse([]byte(cfg))
		if err != nil {
			t.Fatalf("%s: %v", provider, err)
		}
		if w := strings.Join(c.Warnings(), "\n"); strings.Contains(w, "stock engine image") {
			t.Errorf("%s: unexpected extension warning:\n%s", provider, w)
		}
	}
}

func TestStockEngineImage(t *testing.T) {
	for image, stock := range map[string]bool{
		DefaultEngineImage:                                     true,
		"ghcr.io/lldeters/duckdb-engine:2.0.0":                 true,
		"quackmux/duckdb-engine:2.0.0":                         true,
		"duckdb-engine:2.0.0":                                  true,
		"registry.example.com/duckdb-engine:2.0.0-1.2.3":       true,
		"registry.example.com/duckdb-engine:2.0.0-lake":        false,
		"quackmux/duckdb-engine:dev":                           false,
		"quackmux/my-duckdb-engine:2.0.0":                      false,
		"ghcr.io/lldeters/duckdb-engine@sha256:0123456789abcd": false,
	} {
		if got := stockEngineImageRE.MatchString(image); got != stock {
			t.Errorf("%s: stock %v, want %v", image, got, stock)
		}
	}
}
