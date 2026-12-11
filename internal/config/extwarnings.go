package config

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// stockEngineExtensions are the extensions of the stock engine image
// (images/engine, DUCKDB_EXTENSIONS "quack httpfs") and those statically
// linked into the DuckDB CLI it runs.
var stockEngineExtensions = []string{"autocomplete", "core_functions", "httpfs", "icu", "json", "parquet", "quack", "shell"}

// stockEngineImageRE matches the references of the stock engine image: the
// release tags <duckdb>-<quackmux> and <duckdb> of a duckdb-engine
// repository (images/engine builds it as quackmux/duckdb-engine:<duckdb>).
// Images with more extensions get a tag of their own (images/engine/README.md
// uses 2.0.0-lake).
var stockEngineImageRE = regexp.MustCompile(`(^|/)duckdb-engine:[0-9]+\.[0-9]+\.[0-9]+(-[0-9]+\.[0-9]+\.[0-9]+)?$`)

// extensionUses maps text in the engine SQL to the extensions it needs (as
// DUCKDB_EXTENSIONS of the image build names them). Like the catalog
// warnings, a heuristic on the text, not a parser.
var extensionUses = []struct {
	re         *regexp.Regexp
	extensions []string
}{
	{regexp.MustCompile(`(?i)\btype\s+'?iceberg\b`), []string{"iceberg"}},
	{regexp.MustCompile(`(?i)\bcredential_chain\b`), []string{"aws"}},
	{regexp.MustCompile(`(?i)\btype\s+'?ducklake\b|'ducklake:`), []string{"ducklake"}},
	{regexp.MustCompile(`(?i)\btype\s+'?postgres(ql)?\b|'postgres(ql)?:`), []string{"postgres_scanner"}},
	{regexp.MustCompile(`(?i)\btype\s+'?mysql\b|'mysql:`), []string{"mysql_scanner"}},
	{regexp.MustCompile(`(?i)\btype\s+'?sqlite\b|'sqlite:`), []string{"sqlite_scanner"}},
	{regexp.MustCompile(`(?i)\btype\s+'?azure\b|'(az|abfss)://`), []string{"azure"}},
	{regexp.MustCompile(`(?i)\bdelta_scan\s*\(`), []string{"delta"}},
}

// loadInstallRE finds LOAD and INSTALL statements and the extension they name.
var loadInstallRE = regexp.MustCompile(`(?i)(?:^|;)\s*(?:force\s+)?(?:load|install)\s+'?([a-z0-9_]+)`)

// extensionAliases maps names LOAD accepts to the extension names of
// DUCKDB_EXTENSIONS.
var extensionAliases = map[string]string{
	"postgres": "postgres_scanner", "mysql": "mysql_scanner", "sqlite": "sqlite_scanner", "sqlite3": "sqlite_scanner",
	"s3": "httpfs", "http": "httpfs", "https": "httpfs",
}

// extensionDependencies lists extensions that an extension loads in turn
// (with autoinstall off, they must be in the image as well).
var extensionDependencies = map[string][]string{"iceberg": {"avro"}}

// engineImage returns the image of a profile's engine container, chosen like
// the kubernetes provider does: profiles.<name>.image, else the image of the
// engine container in the pod template, else DefaultEngineImage.
func engineImage(p Profile) string {
	if p.Image != "" {
		return p.Image
	}
	if t := p.PodTemplate; t != nil {
		for _, c := range t.Spec.Containers {
			if c.Name == engineContainerName && c.Image != "" {
				return c.Image
			}
		}
	}
	return DefaultEngineImage
}

// extensionWarnings warns about engine SQL that needs extensions the stock
// engine image lacks: autoinstall is off and the extension directory is
// read-only, so the engine fails to start ("Extension ... not found").
func extensionWarnings(name string, p Profile) []string {
	image := engineImage(p)
	if !stockEngineImageRE.MatchString(image) {
		return nil
	}
	sql := lineCommentRE.ReplaceAllString(p.InitSQL, "") + ";\n" + lineCommentRE.ReplaceAllString(p.PostStartSQL, "")
	var missing []string
	var add func(ext string)
	add = func(ext string) {
		if !slices.Contains(stockEngineExtensions, ext) && !slices.Contains(missing, ext) {
			missing = append(missing, ext)
			for _, dep := range extensionDependencies[ext] {
				add(dep)
			}
		}
	}
	for _, u := range extensionUses {
		if u.re.MatchString(sql) {
			for _, ext := range u.extensions {
				add(ext)
			}
		}
	}
	for _, m := range loadInstallRE.FindAllStringSubmatch(sql, -1) {
		ext := strings.ToLower(m[1])
		if alias, ok := extensionAliases[ext]; ok {
			ext = alias
		}
		add(ext)
	}
	if len(missing) == 0 {
		return nil
	}
	return []string{fmt.Sprintf("profiles.%s: its SQL needs the extensions %s, which the stock engine image %s "+
		"does not contain (only quack and httpfs; it installs nothing at run time): the engine will fail to start; "+
		"use an image built with DUCKDB_EXTENSIONS=\"quack httpfs %s\" (images/engine/README.md, \"Weitere "+
		"Extensions\")", name, strings.Join(missing, ", "), image, strings.Join(missing, " "))}
}
