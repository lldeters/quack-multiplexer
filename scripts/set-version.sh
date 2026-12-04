#!/usr/bin/env bash
#
# set-version.sh VERSION points every reference to the published images at
# release VERSION (without the "v"): ghcr.io/lldeters/quackmux:VERSION and
# ghcr.io/lldeters/duckdb-engine:<duckdb>-VERSION, with <duckdb> the
# DUCKDB_VERSION of the Makefile, and sets version and appVersion of the Helm
# chart to VERSION, and the release the deployment guide (docs/deployment.md)
# downloads: its line VERSION=... The release notes in docs/releases keep the
# images of their release. See docs/releasing.md.
#
# IMAGE_REGISTRY overrides the registry prefix (default ghcr.io/lldeters).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

version=${1:-}
if ! [[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
	echo "usage: scripts/set-version.sh MAJOR.MINOR.PATCH[-PRERELEASE]" >&2
	exit 2
fi
registry=${IMAGE_REGISTRY:-ghcr.io/lldeters}
duckdb=$(sed -n 's/^DUCKDB_VERSION *?= *//p' Makefile)
re="${registry//./\\.}"

git grep -lE "$re/(quackmux|duckdb-engine):" -- ':!.github' ':!scripts' ':!docs/releases' | while read -r f; do
	# perl, not sed -i: the same command works with GNU and BSD tools.
	VERSION=$version DUCKDB=$duckdb RE=$re perl -pi -e '
		s{($ENV{RE}/quackmux):[0-9][0-9A-Za-z._-]*[0-9A-Za-z_]}{$1:$ENV{VERSION}}g;
		s{($ENV{RE}/duckdb-engine):[0-9][0-9A-Za-z._-]*[0-9A-Za-z_]}{$1:$ENV{DUCKDB}-$ENV{VERSION}}g;
	' "$f"
	echo "updated $f"
done
chart=deploy/helm/quackmux/Chart.yaml
VERSION=$version perl -pi -e '
	s{^version: .*}{version: $ENV{VERSION}};
	s{^appVersion: .*}{appVersion: "$ENV{VERSION}"};
' "$chart"
echo "updated $chart"
guide=docs/deployment.md
VERSION=$version perl -pi -e 's{^VERSION=\S*}{VERSION=$ENV{VERSION}}' "$guide"
echo "updated $guide"
bash scripts/check-image-refs.sh "$version"
