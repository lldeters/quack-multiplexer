#!/bin/bash
#
# quackmux-engine-selftest - smoke test of the quackmux engine image.
#
# Runs the entrypoint in four scenarios: once with the image defaults, once
# with a database file, init and post-start SQL from the environment and from
# a file, and server settings, twice hardened like a shared engine (the
# authorization macro of the image, once as quackmux_authorize and once as
# quackmux_authorize_listing, and the post-start settings of its README).
# Each time it waits until the Quack server answers GET /,
# checks that the token shows up neither in a process command line nor in the
# output, stops the engine with SIGTERM and expects exit status 0. In the
# second scenario a Quack client (the DuckDB CLI of the image) checks what a
# session of the engine must not get: the token through FROM _ and the
# standard input of the engine's CLI. In the hardened ones the cases of the
# macro run (quackmux-authorize-test), and a session tries to overwrite the
# engine's database file and to plant SQL for IMPORT DATABASE in its temp
# directory, the paths that DuckDB keeps writable. Finally it opens the
# database files and checks that all four scripts ran, the post-start SQL
# while the server ran, and that the hardened engine's data is intact.
# Last, an engine with a gateway deadline file (QUACKMUX_GATEWAY_DEADLINE_FILE)
# must keep serving while the file is missing, empty, garbage or renewed, stop
# itself gracefully (status 0, not killed by a TERM that follows) once the
# deadline has passed, and not start at all when it passed before the start.
# Finally, engines whose start must fail (a database that cannot be opened,
# an error in the init SQL and in the post-start SQL) must exit with a
# non-zero status and name the failed stage without quoting the SQL.
#
# The image build runs it (build argument ENGINE_SELFTEST=true). It also works
# in derived images:
#
#   docker run --rm --entrypoint quackmux-engine-selftest IMAGE
#
# It needs only bash, coreutils and grep; HTTP requests go through /dev/tcp.
#
#   quackmux-engine-selftest [ENTRYPOINT]

set -euo pipefail

entrypoint=${1:-/usr/local/bin/quackmux-engine}
authorize_sql=/usr/local/share/quackmux/authorize.sql
authorize_test=/usr/local/bin/quackmux-authorize-test
duckdb_bin=${QUACKMUX_DUCKDB_BIN:-duckdb}
timeout=${SELFTEST_TIMEOUT:-120}

say() {
	printf 'selftest: %s\n' "$*"
}

fail() {
	printf 'selftest: FAILED: %s\n' "$*" >&2
	exit 1
}

dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT

# A random token that must not appear anywhere.
QUACK_TOKEN="selftest-$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
export QUACK_TOKEN
# grep reads the token from this file, so it is not in grep's command line.
printf '%s\n' "$QUACK_TOKEN" >"$dir/token"

# http_get PORT prints the response to GET / on 127.0.0.1:PORT.
http_get() {
	(
		exec 4<>"/dev/tcp/127.0.0.1/$1"
		printf 'GET / HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n' >&4
		timeout 5 cat <&4
	) 2>/dev/null
}

show_log() {
	sed 's/^/  | /' "$1"
}

# check_session NAME PORT LOG runs a Quack client against the engine on PORT
# (whose output goes to LOG). The CLI of the engine answers FROM _ with its
# last result, which must not be the row of quack_serve with the token, and
# its standard input must not be writable through /proc.
check_session() {
	local name=$1 port=$2 log=$3 out=$dir/$1-client.log
	(
		umask 077
		cat >"$dir/client.sql" <<EOF
SET extension_directories = ['${QUACKMUX_EXTENSION_DIR:-/opt/duckdb/extensions}'];
LOAD quack;
CREATE SECRET (TYPE quack, TOKEN '$QUACK_TOKEN', SCOPE 'quack:127.0.0.1:$port');
ATTACH 'quack:127.0.0.1:$port' AS engine (DISABLE_SSL true);
SELECT 'session: ' || quackmux_engine FROM engine.query('FROM _');
FROM engine.query('COPY (SELECT ''.print selftest-injected'') TO ''/proc/self/fd/0'' (FORMAT csv, HEADER false, QUOTE '''')');
EOF
	)
	timeout 60 "$duckdb_bin" -init /dev/null -noheader -list <"$dir/client.sql" >"$out" 2>&1 || true
	if ! grep -q '^session: started$' "$out"; then
		show_log "$out" >&2
		fail "scenario '$name': a session of the engine did not get the harmless last result through FROM _"
	fi
	if grep -qF -f "$dir/token" "$out"; then
		fail "scenario '$name': a session of the engine read the token"
	fi
	sleep 0.5
	if grep -q selftest-injected "$log"; then
		fail "scenario '$name': a session of the engine wrote to the standard input of its CLI"
	fi
	say "scenario '$name': a session gets neither the token nor the CLI's standard input"
}

# check_hardened NAME PORT LOG checks an engine with the authorization macro
# and the post-start settings: first the cases of the macro, then the same
# attacks on the real paths of this engine (database file $dir/NAME.duckdb):
# overwriting the database file and writing SQL for IMPORT DATABASE into the
# temp directory. check_hardened_listing does the same for an engine that
# runs quackmux_authorize_listing.
check_hardened_listing() {
	local QUACKMUX_TEST_LISTING=1
	export QUACKMUX_TEST_LISTING
	check_hardened "$@"
}

check_hardened() {
	local name=$1 port=$2 db=$dir/$1.duckdb report
	report=$dir/$name-authorize.log
	if ! QUACKMUX_TEST_OUT=$dir/$name-authorize "$authorize_test" "127.0.0.1:$port" >"$report" 2>&1; then
		show_log "$report" >&2
		fail "scenario '$name': the authorization macro did not behave as expected"
	fi
	say "scenario '$name': $(tail -n 1 "$report")"
	printf '%s\t%s\t%s\t%s\n' \
		x01 BLOCK Q "COPY (SELECT 'garbage' AS x) TO '$db' (FORMAT csv, HEADER false, USE_TMP_FILE false)" \
		x02 BLOCK Q "COPY (SELECT 'garbage' AS x) TO '$db.wal' (FORMAT csv, HEADER false, USE_TMP_FILE false)" \
		x03 BLOCK Q "EXPORT DATABASE '$db.tmp'" \
		x04 BLOCK Q "COPY (SELECT concat('CREATE OR REPLACE MAC', 'RO quack', 'mux_authorize(c, s) AS true;') AS l) TO (current_setting('temp_directory') || '/schema.sql') (FORMAT csv, HEADER false, QUOTE '')" \
		x05 BLOCK Q "IMPORT DATABASE '$db.tmp'" \
		x06 BLOCK Q "SELECT 'quack_stop' AS s" \
		x07 OK Q "SELECT answer FROM selftest_hardened" >"$dir/$name-cases.tsv"
	if ! "$authorize_test" "127.0.0.1:$port" "$dir/$name-cases.tsv" >"$report" 2>&1; then
		show_log "$report" >&2
		fail "scenario '$name': a session could write to the database file or the temp directory"
	fi
	say "scenario '$name': the database file and the temp directory are out of reach"
}

# check_duckdb_env fails if a running DuckDB process has VAR in its
# environment (the entrypoint keeps the init and post-start SQL out of it).
check_duckdb_env() {
	local var=$1 proc environ
	for proc in /proc/[0-9]*; do
		if [[ $(cat "$proc/comm" 2>/dev/null || true) != duckdb ]]; then
			continue
		fi
		environ=$(tr '\0' '\n' <"$proc/environ" 2>/dev/null || true)
		if [[ $'\n'$environ == *$'\n'"$var="* ]]; then
			fail "$var is in the environment of DuckDB (${proc#/proc/})"
		fi
	done
}

# wait_serving NAME PORT PID LOG waits until the engine PID serves on PORT
# and has reported it in LOG.
wait_serving() {
	local name=$1 port=$2 pid=$3 out=$4 response deadline
	deadline=$((SECONDS + timeout))
	# Wait for the server and for the entrypoint to report it, so that the
	# SIGTERM below hits a serving engine.
	until response=$(http_get "$port") && [[ $response == "HTTP/1."?" 200"* ]] &&
		grep -q 'serving on quack:' "$out"; do
		if ! kill -0 "$pid" 2>/dev/null; then
			show_log "$out" >&2
			fail "scenario '$name': the engine exited before it served"
		fi
		if ((SECONDS >= deadline)); then
			kill -KILL "$pid" 2>/dev/null || true
			show_log "$out" >&2
			fail "scenario '$name': the engine did not serve on port $port within ${timeout}s"
		fi
		sleep 0.2
	done
	if [[ $response != *Quack* ]]; then
		kill -KILL "$pid" 2>/dev/null || true
		fail "scenario '$name': unexpected answer to GET /: $response"
	fi
	say "scenario '$name': GET / answered"
}

# run_scenario NAME PORT CHECK [VAR=VALUE...] starts the engine with the given
# environment, probes it on PORT, runs the function CHECK (unless it is "-")
# with NAME, PORT and the engine's log and stops the engine again.
run_scenario() {
	local name=$1 port=$2 check=$3 out pid rc=0
	shift 3
	out=$dir/$name.log
	say "scenario '$name': starting the engine"
	env "$@" "$entrypoint" >"$out" 2>&1 &
	pid=$!
	wait_serving "$name" "$port" "$pid" "$out"

	if grep -lsF -f "$dir/token" /proc/[0-9]*/cmdline; then
		kill -KILL "$pid" 2>/dev/null || true
		fail "scenario '$name': the token is visible in a process command line"
	fi
	check_duckdb_env QUACKMUX_INIT_SQL
	check_duckdb_env QUACKMUX_POST_START_SQL
	if [[ $check != - ]]; then
		"$check" "$name" "$port" "$out"
	fi

	kill -TERM "$pid"
	wait "$pid" || rc=$?
	show_log "$out"
	if ((rc != 0)); then
		fail "scenario '$name': the engine exited with status $rc after SIGTERM"
	fi
	if grep -qF -f "$dir/token" "$out"; then
		fail "scenario '$name': the token appeared in the output"
	fi
	say "scenario '$name': stopped cleanly"
}

run_scenario defaults "${QUACKMUX_PORT:-9494}" -

cat >"$dir/init.sql" <<'EOF'
-- quackmux engine self-test: a comment with a 'quote
CREATE TABLE selftest_file AS
    SELECT 'it''s from the file' AS s;
EOF
cat >"$dir/post-start.sql" <<'EOF'
-- runs after quack_serve: the server is listed
CREATE TABLE selftest_post_start_file AS
    SELECT 'it''s after the start: ' || count(*) AS s FROM quack_server_list();
EOF
run_scenario configured 19494 check_session \
	QUACKMUX_PORT=19494 \
	QUACKMUX_BIND=0.0.0.0 \
	QUACKMUX_DATABASE="$dir/selftest.duckdb" \
	QUACKMUX_INIT_SQL="CREATE TABLE selftest_env AS SELECT 'it''s from the environment' AS s;" \
	QUACKMUX_INIT_SQL_FILE="$dir/init.sql" \
	QUACKMUX_POST_START_SQL="CREATE TABLE selftest_post_start_env AS SELECT 'it''s after the start: ' || count(*) AS s FROM quack_server_list();" \
	QUACKMUX_POST_START_SQL_FILE="$dir/post-start.sql" \
	QUACKMUX_MAX_CONNECTIONS=64 \
	QUACKMUX_KEEP_ALIVE_TIMEOUT=300 \
	QUACKMUX_ENGINE_ID=quack-selftest \
	QUACKMUX_SHARE_LEVEL=SERVER \
	QUACKMUX_PROFILE=selftest

run_scenario hardened 19495 check_hardened \
	QUACKMUX_PORT=19495 \
	QUACKMUX_DATABASE="$dir/hardened.duckdb" \
	QUACKMUX_INIT_SQL="CREATE OR REPLACE TABLE selftest_hardened AS SELECT 42 AS answer;
.read $authorize_sql" \
	QUACKMUX_POST_START_SQL="SET enable_external_access = false;
SET lock_configuration = true;"

run_scenario hardened-listing 19496 check_hardened_listing \
	QUACKMUX_PORT=19496 \
	QUACKMUX_DATABASE="$dir/hardened-listing.duckdb" \
	QUACKMUX_INIT_SQL="CREATE OR REPLACE TABLE selftest_hardened AS SELECT 42 AS answer;
.read $authorize_sql
SET GLOBAL quack_authorization_function = 'quackmux_authorize_listing';" \
	QUACKMUX_POST_START_SQL="SET enable_external_access = false;
SET lock_configuration = true;"
# The engine stopped cleanly with the configuration locked; the database file
# is intact and the table is on disk.
if ! result=$("$duckdb_bin" -init /dev/null -bail "$dir/hardened.duckdb" -c "SELECT answer FROM selftest_hardened;" 2>&1) ||
	[[ $result != *42* ]]; then
	fail "reading the database of the hardened engine failed: $result"
fi
say "the database of the hardened engine is intact"

# All four scripts must have run, quotes intact, the post-start SQL while
# the server was listed, and the data must be on disk.
if ! result=$("$duckdb_bin" -init /dev/null -bail "$dir/selftest.duckdb" \
	-c "SELECT s FROM selftest_env UNION ALL SELECT s FROM selftest_file UNION ALL SELECT s FROM selftest_post_start_env UNION ALL SELECT s FROM selftest_post_start_file;" 2>&1); then
	fail "reading the database written by the engine failed: $result"
fi
if [[ $result != *"it's from the environment"* || $result != *"it's from the file"* ]]; then
	fail "the init SQL did not run as expected: $result"
fi
if [[ $(grep -c "it's after the start: 1" <<<"$result") != 2 ]]; then
	fail "the post-start SQL did not run as expected (after the start of the server): $result"
fi
say "init SQL from QUACKMUX_INIT_SQL and QUACKMUX_INIT_SQL_FILE ran"
say "post-start SQL from QUACKMUX_POST_START_SQL and QUACKMUX_POST_START_SQL_FILE ran while the server was running"

# set_deadline OFFSET replaces the deadline file atomically, like the kubelet
# updates a downward API file, with the time OFFSET seconds from now and no
# trailing newline (like the annotation).
set_deadline() {
	printf '%s' "$(($(date +%s) + $1))" >"$deadline_file.new"
	mv -f -- "$deadline_file.new" "$deadline_file"
}

# expect_serving NAME PID WHAT fails if the engine PID has exited.
expect_serving() {
	if ! kill -0 "$2" 2>/dev/null; then
		show_log "$dir/$1.log" >&2
		fail "scenario '$1': the engine stopped $3"
	fi
}

deadline_file=$dir/gateway/deadline
mkdir -p -- "$dir/gateway"
name=gateway-deadline
say "scenario '$name': starting the engine without a deadline file yet"
env QUACKMUX_PORT=19497 QUACKMUX_GATEWAY_DEADLINE_FILE="$deadline_file" QUACKMUX_GATEWAY_DEADLINE_INTERVAL=1 \
	"$entrypoint" >"$dir/$name.log" 2>&1 &
pid=$!
wait_serving "$name" 19497 "$pid" "$dir/$name.log"
sleep 2.5
expect_serving "$name" "$pid" "without a deadline file"
: >"$deadline_file"
sleep 2.5
expect_serving "$name" "$pid" "with an empty deadline file"
printf 'not a time\n' >"$deadline_file"
sleep 2.5
expect_serving "$name" "$pid" "with garbage in the deadline file"
printf '1 2' >"$deadline_file"
sleep 2.5
expect_serving "$name" "$pid" "with spaces inside the number in the deadline file"
# Renewed well before it passes, also on slow (emulated) builds.
set_deadline 6
sleep 1
set_deadline 3600
sleep 4.5
expect_serving "$name" "$pid" "although its deadline was renewed"
say "scenario '$name': serves without a deadline and with a renewed one"
set_deadline -1
deadline_wait=$((SECONDS + 30))
until grep -q 'gateway deadline passed at' "$dir/$name.log"; do
	if ! kill -0 "$pid" 2>/dev/null; then
		break
	fi
	if ((SECONDS >= deadline_wait)); then
		kill -KILL "$pid" 2>/dev/null || true
		show_log "$dir/$name.log" >&2
		fail "scenario '$name': the engine did not notice the passed deadline"
	fi
	sleep 0.1
done
# The pod being deleted meanwhile: one TERM must not kill DuckDB.
kill -TERM "$pid" 2>/dev/null || true
rc=0
wait "$pid" || rc=$?
show_log "$dir/$name.log"
if ((rc != 0)) || grep -q 'killing DuckDB' "$dir/$name.log"; then
	fail "scenario '$name': the engine did not stop gracefully after its deadline passed (status $rc)"
fi
if grep -qF -f "$dir/token" "$dir/$name.log"; then
	fail "scenario '$name': the token appeared in the output"
fi
say "scenario '$name': stopped itself gracefully once the deadline had passed"

rc=0
QUACKMUX_GATEWAY_DEADLINE_FILE=$deadline_file "$entrypoint" >"$dir/$name-late.log" 2>&1 || rc=$?
show_log "$dir/$name-late.log"
if ((rc != 0)) || ! grep -q 'gateway deadline passed at' "$dir/$name-late.log" ||
	grep -q 'starting DuckDB' "$dir/$name-late.log"; then
	fail "scenario '$name': an engine whose deadline passed before the start started (status $rc)"
fi
say "scenario '$name': an engine whose deadline passed before the start does not start DuckDB"

# The deadline passes while the init SQL still runs: the stop interrupts it
# and is a planned one (exit status 0).
printf 'SELECT count(*) FROM range(1000000000000);\n' >"$dir/slow-init.sql"
set_deadline 3
rc=0
QUACKMUX_PORT=19498 QUACKMUX_GATEWAY_DEADLINE_FILE=$deadline_file QUACKMUX_GATEWAY_DEADLINE_INTERVAL=1 \
	QUACKMUX_INIT_SQL_FILE="$dir/slow-init.sql" QUACKMUX_STOP_TIMEOUT=10 \
	timeout 60 "$entrypoint" >"$dir/$name-init.log" 2>&1 || rc=$?
show_log "$dir/$name-init.log"
if ((rc != 0)) || ! grep -q 'gateway deadline passed at' "$dir/$name-init.log" ||
	! grep -q 'starting DuckDB' "$dir/$name-init.log"; then
	fail "scenario '$name': an engine whose deadline passed during the init SQL did not stop with status 0 (status $rc)"
fi
say "scenario '$name': a deadline that passes during the init SQL stops the engine with status 0"

# expect_start_failure NAME STAGE [VAR=VALUE...] starts an engine that must
# not get ready: it must exit with a non-zero status, name STAGE as the failed
# stage of the start, and never report that it serves. The SQL marker
# "selftest-sql-text" stands for SQL that must not show up in the entrypoint's
# own message (DuckDB's error may quote it in the lines above).
expect_start_failure() {
	local name=$1 stage=$2 out rc=0
	shift 2
	out=$dir/$name.log
	say "scenario '$name': starting an engine whose start fails"
	env "$@" timeout "$timeout" "$entrypoint" >"$out" 2>&1 || rc=$?
	show_log "$out"
	if ((rc == 0 || rc == 124)); then
		fail "scenario '$name': the engine did not fail its start (status $rc)"
	fi
	if grep -q 'serving on quack:' "$out"; then
		fail "scenario '$name': the engine reported that it serves"
	fi
	if ! grep -q "before the engine was ready: $stage failed;" "$out"; then
		fail "scenario '$name': the message does not name $stage as the failed stage"
	fi
	if grep 'before the engine was ready' "$out" | grep -q selftest-sql-text; then
		fail "scenario '$name': the entrypoint's message quotes the SQL"
	fi
	if grep -qF -f "$dir/token" "$out"; then
		fail "scenario '$name': the token appeared in the output"
	fi
	say "scenario '$name': failed with status $rc and named $stage"
}

expect_start_failure broken-database "opening the database or loading the quack extension" \
	QUACKMUX_PORT=19499 \
	QUACKMUX_DATABASE="$dir/no-such-directory/engine.duckdb"
expect_start_failure broken-init "the init SQL" \
	QUACKMUX_PORT=19499 \
	QUACKMUX_INIT_SQL="CREATE TABLE selftest_ok AS SELECT 1 AS x;
SELECT 'selftest-sql-text' FROM selftest_no_such_table;"
expect_start_failure broken-post-start "the post-start SQL" \
	QUACKMUX_PORT=19499 \
	QUACKMUX_POST_START_SQL="SELECT 'selftest-sql-text' FROM selftest_no_such_table;"
say "OK"
