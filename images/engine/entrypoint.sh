#!/bin/bash
#
# quackmux-engine - entrypoint of the quackmux DuckDB engine image.
#
# Implements the engine container contract of quackmux (see
# internal/engine/initsql.go and images/engine/README.md): it opens
# QUACKMUX_DATABASE with the DuckDB CLI, loads the quack extension, runs the
# init SQL and then serves the Quack protocol over plain HTTP on
# QUACKMUX_BIND:QUACKMUX_PORT (default 0.0.0.0:9494) with the token from
# QUACK_TOKEN. The post-start SQL runs right after the server has started, on
# the same connection (for settings that would break the start, such as
# SET enable_external_access = false). It stays in the foreground until
# SIGTERM, SIGINT or SIGHUP and then stops the server gracefully. Run it under
# an init process that forwards signals (the image uses tini).
#
# The DuckDB CLI has no daemon mode: it serves only while it runs, and it exits
# as soon as its stdin reaches EOF. Its stdin is therefore a FIFO in a private
# directory that this script holds open read-write on fd 3, and all statements
# are written to fd 3 instead of being passed as arguments. The init and
# post-start SQL are handed over as private files that DuckDB reads with
# .read, so they are executed byte for byte and can contain any quoting. The
# token is read inside DuckDB with getenv('QUACK_TOKEN'); it never appears in
# a command line, a statement, a result or a log line. Never enable xtrace
# (set -x) in this script.
#
# With QUACKMUX_GATEWAY_DEADLINE_FILE, a watcher checks the gateway deadline
# in that file every 30 seconds (QUACKMUX_GATEWAY_DEADLINE_INTERVAL): the
# Unix time by which a gateway promises to have renewed it (quackmux,
# engine.gatewayTimeout). Once it has passed, no gateway manages the engine
# any more, and it stops gracefully as on SIGTERM. A missing or empty file, or
# one without a number, means no deadline.
#
# Every connection can read the last result of the CLI's own connection
# (FROM _, a replacement scan of the CLI) and the statements the CLI read from
# its stdin (shell_history()). Only harmless statements and the .read commands
# go through the FIFO, and the last statement leaves a harmless result.

set -euo pipefail

readonly prog=quackmux-engine
# Exit status for configuration errors (EX_CONFIG in sysexits.h).
readonly ex_config=78
# Characters allowed in paths that are written into DuckDB dot commands.
readonly safe_path_re='^[A-Za-z0-9._/-]+$'
readonly bind_re='^[][A-Za-z0-9._:-]+$'

# State shared with the signal handlers.
signal_count=0   # signals handled so far (TERM/INT/HUP and the deadline)
term_signals=0   # TERM/INT/HUP signals received so far
stop_requested=0 # set by the first signal or the deadline
force_kill=0     # set by a second TERM/INT/HUP: kill DuckDB without waiting

workdir=       # private directory with the FIFO, removed once DuckDB serves
duckdb_pid=    # PID of the DuckDB CLI
duckdb_status= # exit status of the DuckDB CLI once collected
serving=0      # 1 once the server runs and the post-start SQL is done
post_start=0   # 1 if there is post-start SQL
watcher_pid=   # PID of the gateway deadline watcher
deadline_stop=0 # the stop was requested by the gateway deadline
deadline=      # gateway deadline read last (Unix seconds), empty if none

log() {
	printf '%s: %s\n' "$prog" "$*" >&2
}

config_error() {
	log "configuration error: $*"
	exit "$ex_config"
}

# printable VALUE prints VALUE with control characters replaced (log lines).
printable() {
	printf '%s' "${1//[[:cntrl:]]/?}"
}

# sql_string VALUE prints VALUE as a single-quoted SQL string literal.
sql_string() {
	local q="'"
	printf "'%s'" "${1//$q/$q$q}"
}

# positive_int VALUE succeeds for decimal integers from 1 to 999999999.
positive_int() {
	[[ $1 =~ ^[0-9]{1,9}$ ]] && ((10#$1 > 0))
}

# shellcheck disable=SC2317 # called by the traps below
on_signal() {
	signal_count=$((signal_count + 1))
	term_signals=$((term_signals + 1))
	if ((term_signals > 1)); then
		force_kill=1
		log "received SIG$1 again, killing DuckDB"
	elif ((stop_requested)); then
		log "received SIG$1 while shutting down; a second signal kills DuckDB"
	else
		stop_requested=1
		log "received SIG$1, shutting down"
	fi
}

# on_deadline handles SIGUSR1 from the deadline watcher. A TERM that follows
# (the pod is deleted meanwhile) does not kill DuckDB; only a second one does.
# shellcheck disable=SC2317 # called by the USR1 trap
on_deadline() {
	signal_count=$((signal_count + 1))
	if ((stop_requested)); then
		return 0
	fi
	stop_requested=1
	deadline_stop=1
	read_deadline
	deadline_stop_message
}

# deadline_stop_message logs why the engine stops itself and leaves the same
# message for Kubernetes (terminationMessagePath), where quackmux and kubectl
# describe find it.
deadline_stop_message() {
	local at=$deadline message
	if [[ -n $deadline ]]; then
		at=$(date -u -d "@$deadline" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null) || at="@$deadline"
	fi
	message="gateway deadline passed at $at: no gateway renewed it, the engine stops itself"
	log "$message (QUACKMUX_GATEWAY_DEADLINE_FILE); shutting down"
	if [[ -w /dev/termination-log ]]; then
		printf '%s\n' "$message" >/dev/termination-log 2>/dev/null || true
	fi
}

# stop_watcher ends the deadline watcher.
stop_watcher() {
	if [[ -n $watcher_pid ]]; then
		kill "$watcher_pid" 2>/dev/null || true
		watcher_pid=
	fi
}

# shellcheck disable=SC2317 # called by the EXIT trap
cleanup() {
	stop_watcher
	if [[ -n $workdir ]]; then
		rm -rf -- "$workdir" || true
	fi
}

read_settings() {
	if [[ -z ${QUACK_TOKEN:-} ]]; then
		config_error "QUACK_TOKEN is not set (it holds the token that clients, normally the quackmux gateway, must present)"
	fi
	if ((${#QUACK_TOKEN} < 16)); then
		config_error "QUACK_TOKEN is too short (${#QUACK_TOKEN} characters, at least 16 are required)"
	fi

	database=${QUACKMUX_DATABASE:-:memory:}
	case $database in
	-*) config_error "QUACKMUX_DATABASE must not start with '-'" ;;
	*[[:cntrl:]]*) config_error "QUACKMUX_DATABASE must not contain control characters" ;;
	esac

	port=${QUACKMUX_PORT:-9494}
	if [[ ! $port =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then
		config_error "QUACKMUX_PORT must be a port number from 1 to 65535, got '$(printable "$port")'"
	fi
	port=$((10#$port))

	bind=${QUACKMUX_BIND:-0.0.0.0}
	if [[ ! $bind =~ $bind_re ]]; then
		config_error "QUACKMUX_BIND must be a host name or an IP address, got '$(printable "$bind")'"
	fi
	uri="quack:$bind:$port"

	extension_dir=${QUACKMUX_EXTENSION_DIR:-/opt/duckdb/extensions}
	if [[ $extension_dir == *[[:cntrl:]]* ]]; then
		config_error "QUACKMUX_EXTENSION_DIR must not contain control characters"
	fi

	init_sql_file=${QUACKMUX_INIT_SQL_FILE:-}
	if [[ -n $init_sql_file && (! -f $init_sql_file || ! -r $init_sql_file) ]]; then
		config_error "QUACKMUX_INIT_SQL_FILE '$(printable "$init_sql_file")' is not a readable file"
	fi
	post_start_sql_file=${QUACKMUX_POST_START_SQL_FILE:-}
	if [[ -n $post_start_sql_file && (! -f $post_start_sql_file || ! -r $post_start_sql_file) ]]; then
		config_error "QUACKMUX_POST_START_SQL_FILE '$(printable "$post_start_sql_file")' is not a readable file"
	fi

	max_connections=${QUACKMUX_MAX_CONNECTIONS:-}
	if [[ -n $max_connections ]]; then
		if ! positive_int "$max_connections"; then
			config_error "QUACKMUX_MAX_CONNECTIONS must be a positive integer, got '$(printable "$max_connections")'"
		fi
		max_connections=$((10#$max_connections))
	fi

	keep_alive_timeout=${QUACKMUX_KEEP_ALIVE_TIMEOUT:-}
	if [[ -n $keep_alive_timeout ]]; then
		if ! positive_int "$keep_alive_timeout"; then
			config_error "QUACKMUX_KEEP_ALIVE_TIMEOUT must be a positive number of seconds, got '$(printable "$keep_alive_timeout")'"
		fi
		keep_alive_timeout=$((10#$keep_alive_timeout))
	fi

	stop_timeout=${QUACKMUX_STOP_TIMEOUT:-20}
	stop_timeout=${stop_timeout%s}
	if [[ ! $stop_timeout =~ ^[0-9]{1,6}$ ]]; then
		config_error "QUACKMUX_STOP_TIMEOUT must be a number of seconds such as 20 or 20s, got '$(printable "${QUACKMUX_STOP_TIMEOUT:-}")'"
	fi
	stop_timeout=$((10#$stop_timeout))

	deadline_file=${QUACKMUX_GATEWAY_DEADLINE_FILE:-}
	if [[ $deadline_file == *[[:cntrl:]]* ]]; then
		config_error "QUACKMUX_GATEWAY_DEADLINE_FILE must not contain control characters"
	fi
	deadline_interval=${QUACKMUX_GATEWAY_DEADLINE_INTERVAL:-30}
	if ! positive_int "$deadline_interval"; then
		config_error "QUACKMUX_GATEWAY_DEADLINE_INTERVAL must be a positive number of seconds, got '$(printable "$deadline_interval")'"
	fi
	deadline_interval=$((10#$deadline_interval))

	duckdb_bin=${QUACKMUX_DUCKDB_BIN:-duckdb}
	if ! command -v "$duckdb_bin" >/dev/null 2>&1; then
		config_error "DuckDB CLI '$(printable "$duckdb_bin")' not found (QUACKMUX_DUCKDB_BIN)"
	fi
}

# read_deadline sets $deadline to the gateway deadline in the deadline file
# (Unix seconds), or to nothing if there is none: no file configured, a
# missing or empty file, or no number in it.
read_deadline() {
	local value=
	deadline=
	if [[ -n $deadline_file && -r $deadline_file ]]; then
		# A downward API file has no trailing newline: read then fails at EOF
		# but has read the value.
		IFS= read -r -n 32 value <"$deadline_file" 2>/dev/null || true
	fi
	# Trim surrounding whitespace only: "1 2" is garbage, not 12.
	value=${value#"${value%%[![:space:]]*}"}
	value=${value%"${value##*[![:space:]]}"}
	if [[ $value =~ ^[0-9]{1,12}$ ]] && ((10#$value > 0)); then
		deadline=$((10#$value))
	fi
	return 0
}

# deadline_passed succeeds when the gateway deadline has passed.
deadline_passed() {
	local now
	read_deadline
	if [[ -z $deadline ]]; then
		return 1
	fi
	printf -v now '%(%s)T' -1
	((now >= deadline))
}

# start_watcher starts the deadline watcher: a subshell that checks the
# deadline every $deadline_interval seconds and sends SIGUSR1 to this script
# once it has passed. It does not hold the FIFO (fd 3), so DuckDB still sees
# EOF if this script dies.
start_watcher() {
	local main=$$
	if [[ -z $deadline_file ]]; then
		return 0
	fi
	(
		set +e
		trap - TERM INT HUP USR1 EXIT
		# USR1 again at every check after the deadline: a signal that
		# arrives just before the main script waits for DuckDB is handled
		# before the wait and does not end it (on_deadline ignores repeats).
		while sleep "$deadline_interval"; do
			if deadline_passed; then
				kill -USR1 "$main" 2>/dev/null || exit 0
			fi
		done
	) 3>&- &
	watcher_pid=$!
}

# is_local_file_database succeeds when QUACKMUX_DATABASE names a local
# database file (not ":memory:" and no URL or extension prefix like "md:").
is_local_file_database() {
	case $database in
	:memory:*) return 1 ;;
	esac
	[[ ! $database =~ ^[A-Za-z][A-Za-z0-9+.-]*: ]]
}

# engine_details describes the engine for log lines. The database is shown
# without its query string, which may carry credentials.
engine_details() {
	local details
	details="database $(printable "${database%%\?*}")"
	if [[ -n ${QUACKMUX_ENGINE_ID:-} ]]; then
		details+=", engine $(printable "$QUACKMUX_ENGINE_ID")"
	fi
	if [[ -n ${QUACKMUX_SHARE_LEVEL:-} ]]; then
		details+=", share level $(printable "$QUACKMUX_SHARE_LEVEL")"
	fi
	if [[ -n ${QUACKMUX_OWNER:-} ]]; then
		details+=", owner $(printable "$QUACKMUX_OWNER")"
	fi
	if [[ -n ${QUACKMUX_SUBDOMAIN:-} ]]; then
		details+=", subdomain $(printable "$QUACKMUX_SUBDOMAIN")"
	fi
	if [[ -n ${QUACKMUX_PROFILE:-} ]]; then
		details+=", profile $(printable "$QUACKMUX_PROFILE")"
	fi
	printf '%s' "$details"
}

# warn_dac_override warns if DuckDB will run with CAP_DAC_OVERRIDE (root with
# the default capabilities of a container): it may open any file regardless
# of its mode, and so may every session with file access, also the FIFO.
warn_dac_override() {
	local key value
	if [[ ! -r /proc/self/status ]]; then
		return 0
	fi
	while read -r key value; do
		if [[ $key == CapEff: && $value =~ ^[0-9a-fA-F]{1,16}$ ]]; then
			# CAP_DAC_OVERRIDE is capability 1.
			if (((16#$value >> 1) & 1)); then
				log "warning: running with CAP_DAC_OVERRIDE (root with the default capabilities): a session with file access can write commands to the standard input of the DuckDB CLI despite its mode 0400; run the engine as a non-root user (the image's default) or without this capability, or harden it (post-start SQL)"
			fi
			return 0
		fi
	done </proc/self/status
}

prepare_workdir() {
	local base=${TMPDIR:-/tmp}
	if ! workdir=$(mktemp -d "$base/$prog.XXXXXXXXXX"); then
		workdir=
		config_error "cannot create a private directory in '$(printable "$base")'; the engine needs a writable /tmp (or TMPDIR)"
	fi
	chmod 0700 "$workdir"
	if [[ ! $workdir =~ $safe_path_re ]]; then
		config_error "the temporary directory '$(printable "$workdir")' contains unsupported characters; point TMPDIR to a plain path"
	fi
	mkfifo -m 0600 "$workdir/stdin"
}

# read_sql_from_env NAME SQL appends a .read of a private copy of SQL (a
# script from the environment) to $bootstrap, unless SQL is blank.
read_sql_from_env() {
	if [[ $2 =~ [^[:space:]] ]]; then
		(umask 077 && printf '%s\n' "$2" >"$workdir/$1.sql")
		bootstrap+=".read $workdir/$1.sql"$'\n'
	fi
}

# read_sql_from_file NAME FILE VAR appends a .read of a private copy of FILE
# (named by the variable VAR) to $bootstrap, unless FILE is empty.
read_sql_from_file() {
	if [[ -n $2 ]]; then
		if ! (umask 077 && cat -- "$2" >"$workdir/$1.sql"); then
			config_error "cannot read $3 '$(printable "$2")'"
		fi
		bootstrap+=".read $workdir/$1.sql"$'\n'
	fi
}

# stage_marker NAME appends commands to $bootstrap that create the file
# stage-NAME in the private directory once DuckDB gets there (.output opens
# the file at once). After a failed start, the last marker tells which stage
# failed (failed_stage) without repeating DuckDB's error, which can quote the
# SQL.
stage_marker() {
	bootstrap+=".output $workdir/stage-$1"$'\n'".output stdout"$'\n'
}

# failed_stage prints the stage of the start that DuckDB did not complete.
failed_stage() {
	if [[ -e $workdir/stage-post-start ]]; then
		echo "the post-start SQL"
	elif [[ -e $workdir/stage-server ]]; then
		echo "starting the Quack server"
	elif [[ -e $workdir/stage-init ]]; then
		echo "the init SQL"
	else
		echo "opening the database or loading the quack extension"
	fi
}

# start_failure_message STATUS logs why the start failed and leaves a short
# message for Kubernetes (terminationMessagePath), which the gateway shows
# with the failed engine. It names the stage only: DuckDB's own error stays in
# the container log.
start_failure_message() {
	local stage message
	stage=$(failed_stage)
	message="$stage failed (DuckDB exit status $1); DuckDB's error is in the engine log"
	log "DuckDB exited with status $1 before the engine was ready: $stage failed; see the DuckDB messages above"
	if [[ -w /dev/termination-log ]]; then
		printf '%s\n' "$message" >/dev/termination-log 2>/dev/null || true
	fi
}

# build_bootstrap sets $bootstrap: the commands that prepare DuckDB, run the
# init SQL (from the environment, then from the file), start the server and
# run the post-start SQL (likewise). After the post-start SQL, DuckDB creates
# the marker file "started"; with -bail it never gets there if an earlier
# statement fails. The SELECT that writes the marker replaces the last result
# of the post-start SQL (see FROM _ above).
build_bootstrap() {
	local nl=$'\n'
	bootstrap="SET extension_directories = [$(sql_string "$extension_dir")];$nl"
	bootstrap+="SET autoinstall_known_extensions = false;$nl"
	bootstrap+="SET autoload_known_extensions = true;$nl"
	bootstrap+="LOAD quack;$nl"
	# Server settings go before the init SQL so that it may override them or
	# lock the configuration (SET lock_configuration = true).
	if [[ -n $max_connections ]]; then
		bootstrap+="SET GLOBAL quack_server_max_connections = $max_connections;$nl"
	fi
	if [[ -n $keep_alive_timeout ]]; then
		bootstrap+="SET GLOBAL quack_server_keep_alive_timeout = $keep_alive_timeout;$nl"
	fi
	stage_marker init
	read_sql_from_env init-env "${QUACKMUX_INIT_SQL:-}"
	read_sql_from_file init-file "$init_sql_file" QUACKMUX_INIT_SQL_FILE
	stage_marker server
	# quack_serve returns a row that includes the token. Selecting only the
	# address keeps the token out of the output and out of FROM _.
	bootstrap+=".output /dev/null$nl"
	bootstrap+="SELECT listen_uri FROM quack_serve($(sql_string "$uri"), token = getenv('QUACK_TOKEN'), allow_other_hostname = true, disable_ssl = true);$nl"
	bootstrap+=".output stdout$nl"
	# The server accepts connections from here on. The post-start SQL runs
	# right away, but clients may already send queries while it runs.
	stage_marker post-start
	local before=${#bootstrap}
	read_sql_from_env post-start-env "${QUACKMUX_POST_START_SQL:-}"
	read_sql_from_file post-start-file "$post_start_sql_file" QUACKMUX_POST_START_SQL_FILE
	if ((${#bootstrap} > before)); then
		post_start=1
	fi
	bootstrap+=".output $workdir/started$nl"
	bootstrap+="SELECT 'started' AS quackmux_engine;$nl"
	bootstrap+=".output stdout$nl"
}

start_duckdb() {
	# Opening the FIFO read-write never blocks, and it keeps a writer around,
	# so DuckDB does not see EOF before this script closes fd 3 (or dies).
	exec 3<>"$workdir/stdin"
	# Nobody may open the FIFO for writing again, not even a SQL session
	# through /proc/<pid>/fd/0 (COPY ... TO): whatever reaches the CLI's stdin
	# runs on its own connection, dot commands such as .shell included. DuckDB
	# still opens it for reading below.
	chmod 0400 "$workdir/stdin"
	(
		# The init and post-start SQL reach DuckDB as files; keep them out
		# of DuckDB's environment, where SQL users could read them with
		# getenv().
		unset QUACKMUX_INIT_SQL QUACKMUX_POST_START_SQL
		exec "$duckdb_bin" -init /dev/null -bail "$database"
	) <"$workdir/stdin" 3>&- &
	duckdb_pid=$!
	# A few hundred bytes, far below the pipe capacity: the write cannot block
	# even if DuckDB has already exited.
	printf '%s' "$bootstrap" >&3
}

# wait_until_serving returns once the server runs (serving=1), DuckDB has
# exited or a stop was requested.
wait_until_serving() {
	local marker=$workdir/started
	while [[ ! -e $marker ]]; do
		if ((stop_requested)) || ! kill -0 "$duckdb_pid" 2>/dev/null; then
			break
		fi
		sleep 0.1 3>&- || true
	done
	if [[ -e $marker ]]; then
		serving=1
	fi
	return 0
}

# wait_while_serving returns when DuckDB exits by itself (setting
# duckdb_status) or when a stop was requested.
wait_while_serving() {
	local rc seen
	while ((!stop_requested)); do
		seen=$signal_count
		rc=0
		wait "$duckdb_pid" || rc=$?
		if ((signal_count == seen)); then
			# Not interrupted by a signal: DuckDB has exited.
			duckdb_status=$rc
			return 0
		fi
	done
	return 0
}

# collect_duckdb_status waits for DuckDB to exit and sets duckdb_status.
collect_duckdb_status() {
	local rc seen
	if [[ -n $duckdb_status ]]; then
		return 0
	fi
	while :; do
		seen=$signal_count
		rc=0
		wait "$duckdb_pid" || rc=$?
		if ((signal_count == seen)); then
			break
		fi
	done
	duckdb_status=$rc
}

# stop_duckdb stops the server, checkpoints a database file and ends the CLI,
# killing it when it does not exit within the stop timeout.
stop_duckdb() {
	local nl=$'\n' commands stop_deadline reason=
	stop_watcher
	# Run every step even if one fails; the CLI still reports errors in its
	# exit status.
	commands=".bail off$nl.output /dev/null$nl"
	commands+="CALL quack_stop($(sql_string "$uri"));$nl"
	if is_local_file_database; then
		# FORCE: abort transactions that clients left open instead of failing.
		commands+="FORCE CHECKPOINT;$nl"
	fi
	commands+=".quit$nl"
	if ((!serving)) && [[ -e $workdir/started ]]; then
		serving=1 # the server came up just now
	fi
	if ((!serving)); then
		# Still starting: interrupt the running init statement. The CLI stops
		# reading its input after SIGINT; the commands below are a fallback.
		kill -INT "$duckdb_pid" 2>/dev/null || true
	fi
	printf '%s' "$commands" >&3 || true
	# EOF after the commands ends the CLI even if .quit is never reached.
	exec 3>&-

	stop_deadline=$((SECONDS + stop_timeout))
	while kill -0 "$duckdb_pid" 2>/dev/null; do
		if ((force_kill)); then
			reason="after a second signal"
		elif ((SECONDS >= stop_deadline)); then
			reason="after the stop timeout of ${stop_timeout}s (QUACKMUX_STOP_TIMEOUT)"
		fi
		if [[ -n $reason ]]; then
			log "killing DuckDB $reason"
			kill -KILL "$duckdb_pid" 2>/dev/null || true
			break
		fi
		sleep 0.2 || true
	done
	collect_duckdb_status
}

# failure_status STATUS maps a DuckDB exit status to the exit status of an
# engine that ended without being asked to: never 0.
failure_status() {
	if (($1 == 0)); then
		echo 1
	else
		echo "$1"
	fi
}

main() {
	trap 'on_signal TERM' TERM
	trap 'on_signal INT' INT
	trap 'on_signal HUP' HUP
	trap on_deadline USR1
	trap cleanup EXIT

	read_settings
	warn_dac_override
	if [[ -n $deadline_file ]]; then
		if deadline_passed; then
			# Started (or restarted) after the gateway was gone.
			deadline_stop_message
			exit 0
		fi
		log "stopping when the gateway deadline in $(printable "$deadline_file") passes (checked every ${deadline_interval}s)"
	fi
	prepare_workdir
	build_bootstrap

	if ((stop_requested)); then
		log "stop requested before DuckDB was started"
		exit 0
	fi
	log "starting DuckDB ($(engine_details))"
	start_watcher
	start_duckdb
	wait_until_serving

	if ((serving)); then
		if ((post_start)); then
			log "ran the post-start SQL"
		fi
		log "serving on $uri over plain HTTP ($(engine_details))"
		# DuckDB has read everything up to here: drop the FIFO path, the copies
		# of the init and post-start SQL and the marker. fd 3 keeps the FIFO
		# itself open.
		rm -rf -- "$workdir"
		workdir=
		wait_while_serving
	fi

	if ((!stop_requested)); then
		collect_duckdb_status
		if ((serving)); then
			log "DuckDB exited unexpectedly with status $duckdb_status"
		else
			start_failure_message "$duckdb_status"
		fi
		exit "$(failure_status "$duckdb_status")"
	fi

	stop_duckdb
	log "DuckDB stopped (exit status $duckdb_status)"
	if ((deadline_stop && !serving)); then
		# The deadline passed while the init SQL ran: interrupting it is the
		# planned stop, not a failure.
		exit 0
	fi
	exit "$duckdb_status"
}

main "$@"
