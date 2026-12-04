#!/usr/bin/env bash
#
# check-image-refs.sh [VERSION] checks that the repository references exactly
# one release of the published images:
#
#   ghcr.io/lldeters/quackmux:<version>
#   ghcr.io/lldeters/duckdb-engine:<duckdb>-<version>
#
# with <duckdb> the DUCKDB_VERSION of the Makefile, and that version and
# appVersion of the Helm chart (deploy/helm/quackmux/Chart.yaml) are that
# release, too: the chart's gateway image tag defaults to appVersion. So is
# the release the deployment guide downloads (its line VERSION=... in
# docs/deployment.md). With VERSION (the release workflow passes the tag
# without its "v"), <version> must be that one. The release notes in
# docs/releases name the images of their own release: only those of
# <version>, docs/releases/<version>.md, are checked, and they must name its
# images. scripts/set-version.sh changes all other references at once
# (docs/releasing.md).
#
# IMAGE_REGISTRY overrides the registry prefix (default ghcr.io/lldeters).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

registry=${IMAGE_REGISTRY:-ghcr.io/lldeters}
want=${1:-}
chart=deploy/helm/quackmux/Chart.yaml
duckdb=$(sed -n 's/^DUCKDB_VERSION *?= *//p' Makefile)
if [ -z "$duckdb" ]; then
	echo "check-image-refs: no DUCKDB_VERSION in the Makefile" >&2
	exit 1
fi
# A release tag starts with a digit (placeholders such as X.Y.Z in the docs do
# not count) and ends with a letter or digit, not with the full stop of a
# sentence.
re="${registry//./\\.}/(quackmux|duckdb-engine):[0-9][0-9A-Za-z._-]*[0-9A-Za-z_]"

refs=$(git grep -hoE "$re" -- ':!.github' ':!scripts' ':!docs/releases' | sort -u)
if [ -z "$refs" ]; then
	echo "check-image-refs: no references to images in $registry" >&2
	exit 1
fi

versions=''
bad=0
while read -r ref; do
	tag=${ref##*:}
	case $ref in
	*/quackmux:*)
		versions+="$tag"$'\n'
		;;
	*/duckdb-engine:*)
		if [[ $tag != "$duckdb"-* ]]; then
			echo "check-image-refs: $ref: the engine tag must be $duckdb-<version> (DUCKDB_VERSION $duckdb)" >&2
			bad=1
			continue
		fi
		versions+="${tag#"$duckdb"-}"$'\n'
		;;
	esac
done <<<"$refs"

versions=$(printf '%s' "$versions" | sort -u)
if [ "$(printf '%s\n' "$versions" | grep -c .)" -ne 1 ]; then
	echo "check-image-refs: the references name more than one release ($(echo "$versions" | tr '\n' ' ')):" >&2
	git grep -nE "$re" -- ':!.github' ':!scripts' ':!docs/releases' >&2
	bad=1
elif [ -n "$want" ] && [ "$versions" != "$want" ]; then
	echo "check-image-refs: the references name release $versions, not $want (run scripts/set-version.sh $want):" >&2
	git grep -nE "$re" -- ':!.github' ':!scripts' ':!docs/releases' >&2
	bad=1
else
	for field in version appVersion; do
		v=$(sed -n "s/^$field: *\"\{0,1\}\([^\" ]*\)\"\{0,1\} *\$/\1/p" "$chart")
		if [ "$v" != "$versions" ]; then
			echo "check-image-refs: $chart: $field is ${v:-missing}, not $versions (run scripts/set-version.sh $versions)" >&2
			bad=1
		fi
	done
	# The deployment guide downloads the binary and the chart of one release:
	# the one whose images it names.
	guide=docs/deployment.md
	guide_versions=$(sed -n 's/^VERSION=//p' "$guide" | sort -u)
	if [ "$guide_versions" != "$versions" ]; then
		echo "check-image-refs: $guide: VERSION is ${guide_versions:-missing}, not $versions (run scripts/set-version.sh $versions)" >&2
		bad=1
	fi
	# The notes of this release become the body of its GitHub release: they
	# must name its images, not those of the notes they were copied from.
	notes=docs/releases/$versions.md
	if [ -f "$notes" ]; then
		while IFS= read -r hit; do
			ref=${hit#*:}
			case $ref in
			*/quackmux:"$versions" | */duckdb-engine:"$duckdb-$versions") ;;
			*)
				echo "check-image-refs: $notes:${hit%%:*}: $ref is not an image of release $versions" >&2
				bad=1
				;;
			esac
		done < <(grep -noE "$re" "$notes" || true)
	fi
fi
if [ "$bad" -ne 0 ]; then
	exit 1
fi
echo "image references: release $versions ($registry/quackmux:$versions, $registry/duckdb-engine:$duckdb-$versions, chart $chart)"
