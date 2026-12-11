#!/usr/bin/env bash
#
# High availability in the kind cluster prepared by setup.sh: the gateway runs
# as two replicas with leader election (deploy/kubernetes/overlays/ha), and
# real DuckDB 2.0 clients keep their attachments through failovers (see
# ../README.md).
#
#   bash test/e2e/kind/ha.sh
#
# The script does what deploy/kubernetes/README.md asks of an operator: it
# generates fresh secrets into an overlay on top of overlays/ha that uses the
# locally built gateway image (test/e2e/kind/.work/ha-overlay), stops the
# running gateway and applies the overlay. The scenarios:
#
#   h1  both replicas are ready; the leader alone carries the label
#       quackmux.io/leader and is the only endpoint of the Service; a client
#       that connects to the follower directly is served all the same: the
#       follower relays its requests to the leader
#   h2  deleting the leader hands over within seconds, make-before-break:
#       the old leader releases the lease at once but keeps its label until
#       its successor serves, and answers until ha.deregistrationDelay after
#       it removed the label; the Service never lacks a serving endpoint,
#       and a client that queries without a pause sees no error
#   h3  a frozen leader (SIGSTOP) loses the lease and its label to the
#       follower; when it resumes it steps down without closing the sessions
#       it still knows and comes back as a ready follower
#   h4  "kubectl rollout restart" completes on its own ("kubectl rollout
#       status" succeeds) with exactly one handover, to a new pod, and is
#       invisible to a client that queries throughout
#   h4b a rollout whose pods could never lead (the gateway may not use the
#       lease in their ha.namespace) stalls: the new pod refuses to start,
#       and the old ones keep serving without a handover
#   h5  the PodDisruptionBudget lets the leader be evicted while the follower
#       is ready (it hands over, invisibly to a client that queries), but
#       never the last ready replica
#   h7  a query of about a minute, running while the leader is deleted,
#       returns its full result: the old leader drains it
#   h8  an ATTACH whose engine is still starting when the leader is deleted
#       attaches all the same: the old leader relays the handshake to its
#       successor, which takes over the starting engine (never a second
#       engine of the key)
#
# At the end both clients must detach cleanly ("detach").
#
# Two clients of one user stay attached through all scenarios: one with the
# default heartbeat timeout (60 s) and one with HEARTBEAT_TIMEOUT 5, whose
# session lease (5 s + session.heartbeatGrace 15 s) is shorter than h3 keeps
# the leader frozen. Afterwards the cluster runs the dev overlay again, so
# that test.sh works as before, and the ConfigMaps and Secrets that only the
# generated overlay used are deleted. h3 freezes the gateway process on its
# kind node (docker exec).
#
# Optional environment (see env.sh for more):
#   HA_OVERLAY         the overlay under test, relative to the generated one
#                      (default ../../../../../deploy/kubernetes/overlays/ha)
#   HA_LEASE           name of the lease (default quackmux-default)
#   HA_FREEZE_SECONDS  how long h3 freezes the leader (default 45: longer than
#                      the session lease of the second client, shorter than
#                      the liveness probe of the gateway tolerates, about 60 s)
#   HA_HANDOVER_SECONDS  how long h2 may take from deleting the leader until
#                      another replica leads (default 12: the old leader
#                      releases the lease; an expiring one takes 15 s or more)
#   HA_GAP_SECONDS     how long the Service may lack a serving endpoint (a
#                      ready one, or a terminating one that still passes its
#                      readiness probe) during an orderly handover (h2, h4,
#                      h5; default 0: the old leader serves until its
#                      successor does; kube-proxy falls back to serving
#                      terminating endpoints since Kubernetes 1.28)
#   HA_LONG_QUERY_SECONDS  how long the query of h7 should run (default 60)
#   HA_DEREGISTRATION_SECONDS  ha.deregistrationDelay of the overlay under
#                      test (default 3): how long a leader that shuts down
#                      keeps its Quack listener open after it removed its
#                      label (h2, h4)
#   ADMIN_LOCAL_PORT   local port of the admin port-forward (default 19696)
#   ATTACH_TIMEOUT     seconds an ATTACH may take (default 180)
#   KEEP_HA=1          keep the HA deployment and the generated overlay (with
#                      its secrets) after the run
set -euo pipefail
# shellcheck source=env.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

need kubectl kind curl docker mkfifo awk sed grep od tr
# Writing to a session whose client died must fail the check, not kill the run.
trap '' PIPE

# The dev overlay names the namespace, the Deployment and the images that
# setup.sh loaded into the cluster; the HA overlay uses the same names.
DEV_OVERLAY_DIR=$OVERLAY_DIR
resolve_names
resolve_images
# The objects of the dev overlay ("KIND NAMESPACE NAME"); restore_dev never
# deletes them. HA_OBJECTS: those of the generated overlay.
DEV_OBJECTS=$(overlay_objects)
HA_OBJECTS=''

HA_WORK=$KIND_DIR/.work
HA_DIR=$HA_WORK/ha-overlay
HA_OVERLAY=${HA_OVERLAY:-../../../../../deploy/kubernetes/overlays/ha}
HA_LEASE=${HA_LEASE:-quackmux-default}
HA_FREEZE_SECONDS=${HA_FREEZE_SECONDS:-45}
HA_HANDOVER_SECONDS=${HA_HANDOVER_SECONDS:-12}
HA_GAP_SECONDS=${HA_GAP_SECONDS:-0}
HA_LONG_QUERY_SECONDS=${HA_LONG_QUERY_SECONDS:-60}
HA_DEREGISTRATION_SECONDS=${HA_DEREGISTRATION_SECONDS:-3}
LEADER_LABEL=quackmux.io/leader
RUN_ID=${RUN_ID:-$(date +%s)}
HA_USER=e2e-ha-$RUN_ID
ADMIN_LOCAL_PORT=${ADMIN_LOCAL_PORT:-19696}
ADMIN_URL=http://127.0.0.1:$ADMIN_LOCAL_PORT
ATTACH_TIMEOUT=${ATTACH_TIMEOUT:-180}
CLIENT_CMD=(kubectl --context "$KUBE_CONTEXT" -n "$NS" exec -i "$CLIENT_POD" -- /usr/local/bin/duckdb)

E2E_WORK=$(make_workdir)
ADMIN_HEADER_FILE=''
PF_PID=''
LEADER='' FOLLOWER='' NEW_LEADER=''
ENGINE_POD=''
SWITCHED=''
FROZEN_NODE='' FROZEN_PID=''
CLIENTS_OPEN=''
GAP_PID='' GAP=''
LOG_PID=''
LOAD_PID='' LOAD_ID='' LOAD_TAG='' LOAD_OFF=''
XS_POD=''
BROKEN_CONFIG=''

# Generated overlay ----------------------------------------------------------------

# random_token prints 64 random hex digits (32 bytes, like "quackmux token").
random_token() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }

sha256_hex() {
	if command -v sha256sum >/dev/null 2>&1; then
		printf '%s' "$1" | sha256sum
	elif command -v shasum >/dev/null 2>&1; then
		printf '%s' "$1" | shasum -a 256
	else
		printf '%s' "$1" | openssl dgst -sha256 -r
	fi | awk '{ print $1 }'
}

# make_overlay writes HA_DIR: HA_OVERLAY with the gateway image of the dev
# overlay and freshly generated secrets (deploy/kubernetes/README.md, "Echte
# Secrets erzeugen").
make_overlay() {
	local name=${GATEWAY_IMAGE%:*} tag=${GATEWAY_IMAGE##*:}
	case $GATEWAY_IMAGE in *@*) die "GATEWAY_IMAGE with a digest is not supported: $GATEWAY_IMAGE" ;; esac
	case $tag in */* | "$GATEWAY_IMAGE") name=$GATEWAY_IMAGE tag=latest ;; esac
	CLIENT_TOKEN=$(random_token)
	ADMIN_TOKEN=$(random_token)
	rm -rf "$HA_DIR"
	(
		umask 077
		mkdir -p "$HA_DIR/secrets"
		random_token >"$HA_DIR/secrets/session-key"
		printf '%s\n' "$ADMIN_TOKEN" >"$HA_DIR/secrets/admin-token"
		cat >"$HA_DIR/secrets/users.yaml" <<EOF
users:
  - name: $HA_USER
    tokens:
      - sha256: "$(sha256_hex "$CLIENT_TOKEN")"
        description: test/e2e/kind/ha.sh
EOF
		cat >"$HA_DIR/kustomization.yaml" <<EOF
# Generated by test/e2e/kind/ha.sh. The secrets are throwaway values.
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - $HA_OVERLAY
images:
  - name: ghcr.io/lldeters/quackmux
    newName: $name
    newTag: $tag
secretGenerator:
  - name: quackmux-session-key
    behavior: replace
    files: [key=secrets/session-key]
  - name: quackmux-admin-token
    behavior: replace
    files: [token=secrets/admin-token]
  - name: quackmux-users
    behavior: replace
    files: [users.yaml=secrets/users.yaml]
EOF
		add_persistent_profile
	)
	if [ -f "$HA_DIR/config.yaml" ]; then HA_PERSISTENT=1; fi
	ADMIN_HEADER_FILE=$E2E_WORK/admin.header
	(umask 077 && printf 'Authorization: Bearer %s\n' "$ADMIN_TOKEN" >"$ADMIN_HEADER_FILE")
}

# add_persistent_profile adds the profile "persistent" of h6 (a data volume
# per user, subdomains default and late) to the configuration of HA_OVERLAY,
# in HA_DIR/config.yaml, if that overlay has a config.yaml with profiles.
HA_PERSISTENT=''
add_persistent_profile() {
	local src=$HA_DIR/$HA_OVERLAY/config.yaml
	[ -f "$src" ] && grep -q '^profiles:$' "$src" || return 0
	cat >"$HA_DIR/persistent-profile.yaml" <<'EOF'
  # Added by test/e2e/kind/ha.sh for h6: a data volume per user.
  persistent:
    description: "test/e2e/kind/ha.sh: a data volume per user"
    allowedShareLevels: [USER]
    allowedSubdomains: [default, late]
    persistence:
      size: 1Gi
    settings:
      memory_limit: 700MB
      threads: "1"
    resources:
      requests:
        cpu: 100m
        memory: 256Mi
      limits:
        cpu: "1"
        memory: 1Gi
EOF
	sed "/^profiles:\$/r $HA_DIR/persistent-profile.yaml" "$src" >"$HA_DIR/config.yaml"
	cat >>"$HA_DIR/kustomization.yaml" <<'EOF'
configMapGenerator:
  - name: quackmux-config
    behavior: replace
    files: [config.yaml=config.yaml]
EOF
}

# Gateway pods and the lease -------------------------------------------------------

gateway_selector() {
	local s
	# shellcheck disable=SC2016 # a Go template, not shell
	s=$(kctl -n "$NS" get deployment "$DEPLOY" \
		-o go-template='{{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}') || return 1
	printf '%s' "${s%,}"
}

# gateway_status prints "NAME READY LEADER" for every gateway pod that is
# running and not being deleted: READY is True or False, LEADER the value of
# the label quackmux.io/leader ("-" without it).
gateway_status() {
	local selector
	selector=$(gateway_selector) || return 1
	# shellcheck disable=SC2016 # a Go template, not shell
	kctl -n "$NS" get pods -l "$selector" -o go-template='{{range .items}}{{if not .metadata.deletionTimestamp}}{{if eq .status.phase "Running"}}{{.metadata.name}} {{$r := "False"}}{{range .status.conditions}}{{if eq .type "Ready"}}{{$r = .status}}{{end}}{{end}}{{$r}} {{or (index .metadata.labels "quackmux.io/leader") "-"}}{{"\n"}}{{end}}{{end}}{{end}}'
}

# label_of POD prints the value of the leader label of POD ("" without it).
label_of() { kctl -n "$NS" get pod "$1" -o go-template='{{index .metadata.labels "quackmux.io/leader"}}' 2>/dev/null | sed 's/<no value>//'; }

# deletion_cost POD prints the pod-deletion-cost annotation of POD ("" without
# it).
deletion_cost() {
	kctl -n "$NS" get pod "$1" -o go-template='{{index .metadata.annotations "controller.kubernetes.io/pod-deletion-cost"}}' 2>/dev/null |
		sed 's/<no value>//'
}

# unlabelled POD succeeds when POD exists and carries no leader label.
unlabelled() {
	kctl -n "$NS" get pod "$1" >/dev/null 2>&1 || return 1
	[ -z "$(label_of "$1")" ]
}

pod_ip() { kctl -n "$NS" get pod "$1" -o jsonpath='{.status.podIP}'; }

# service_endpoints prints the ready addresses of the Service the clients use.
service_endpoints() {
	kctl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$SVC" \
		-o go-template='{{range .items}}{{range .endpoints}}{{if .conditions.ready}}{{index .addresses 0}}{{"\n"}}{{end}}{{end}}{{end}}'
}

# endpoints_are POD succeeds when the Service has exactly one ready endpoint,
# POD.
endpoints_are() {
	local ip
	ip=$(pod_ip "$1") || return 1
	[ -n "$ip" ] && [ "$(service_endpoints)" = "$ip" ]
}

# serving_endpoints prints the addresses of the endpoints of the Service that
# serve: the ready ones and the terminating ones that still pass their
# readiness probe. kube-proxy (Kubernetes 1.28 and later) sends new
# connections to the ready endpoints, and to the serving terminating ones
# while there is no ready endpoint: a client finds a gateway as long as one
# endpoint serves. A leader that shuts down stays ready (and keeps its
# label) until its successor serves (docs/design.md, "Geordnete Übergabe").
serving_endpoints() {
	kctl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$SVC" \
		-o go-template='{{range .items}}{{range .endpoints}}{{if .conditions.serving}}{{index .addresses 0}}{{"\n"}}{{end}}{{end}}{{end}}'
}

lease_transitions() { kctl -n "$NS" get lease "$HA_LEASE" -o jsonpath='{.spec.leaseTransitions}' 2>/dev/null; }

lease_holder() { kctl -n "$NS" get lease "$HA_LEASE" -o jsonpath='{.spec.holderIdentity}' 2>/dev/null; }

# one_leader succeeds when exactly two gateway pods run, both are ready,
# exactly one of them carries the leader label, that one holds the lease, and
# it is the only endpoint of the Service. It sets LEADER and FOLLOWER.
one_leader() {
	local st labelled holder
	st=$(gateway_status) || return 1
	[ "$(nlines "$st")" = 2 ] || return 1
	[ "$(printf '%s\n' "$st" | awk '$2 == "True"' | grep -c .)" = 2 ] || return 1
	labelled=$(printf '%s\n' "$st" | awk '$3 == "true" { print $1 }')
	[ "$(nlines "$labelled")" = 1 ] || return 1
	holder=$(lease_holder) || return 1
	[ "$holder" = "$labelled" ] || return 1
	endpoints_are "$labelled" || return 1
	LEADER=$labelled
	FOLLOWER=$(printf '%s\n' "$st" | awk '$3 != "true" { print $1 }')
}

# leader_is POD succeeds once POD holds the lease, is ready, carries the
# leader label and is the only endpoint of the Service.
leader_is() {
	[ "$(lease_holder)" = "$1" ] || return 1
	gateway_status | awk -v p="$1" '$1 == p && $2 == "True" && $3 == "true" { f = 1 } END { exit !f }' || return 1
	endpoints_are "$1"
}

# leader_other_than POD succeeds once a pod other than POD leads (leader_is).
# It sets NEW_LEADER.
leader_other_than() {
	local holder
	holder=$(lease_holder) || return 1
	[ -n "$holder" ] && [ "$holder" != "$1" ] || return 1
	leader_is "$holder" || return 1
	NEW_LEADER=$holder
}

no_gateway_pods() { [ -z "$(gateway_pods 2>/dev/null)" ]; }

# deployment_counts prints "REPLICAS UPDATED AVAILABLE" of the Deployment.
deployment_counts() {
	kctl -n "$NS" get deployment "$DEPLOY" \
		-o jsonpath='{.status.replicas} {.status.updatedReplicas} {.status.availableReplicas}'
}

# rollout_done succeeds when the Deployment runs two available pods of its
# newest template, one of them the leader (UP-TO-DATE 2, AVAILABLE 2).
rollout_done() { one_leader && [ "$(deployment_counts)" = "2 2 2" ]; }

# template_hash POD prints the pod-template-hash (the ReplicaSet) of POD.
template_hash() { kctl -n "$NS" get pod "$1" -o go-template='{{index .metadata.labels "pod-template-hash"}}'; }

restart_count() {
	kctl -n "$NS" get pod "$1" -o jsonpath='{.status.containerStatuses[?(@.name=="gateway")].restartCount}'
}

# restarted_follower POD COUNT succeeds once the gateway container of POD has
# restarted more than COUNT times and runs as a ready follower again (ready,
# without the leader label).
restarted_follower() {
	local n
	n=$(restart_count "$1") || return 1
	[ -n "$n" ] && [ "$n" -gt "$2" ] || return 1
	gateway_status | awk -v p="$1" '$1 == p && $2 == "True" && $3 == "-" { f = 1 } END { exit !f }'
}

# node_pid POD NODE prints the process id of the gateway container of POD in the
# PID namespace of its kind node.
node_pid() {
	local cid
	cid=$(kctl -n "$NS" get pod "$1" -o jsonpath='{.status.containerStatuses[?(@.name=="gateway")].containerID}') || return 1
	[ -n "$cid" ] || return 1
	docker exec "$2" crictl inspect --output go-template --template '{{.info.pid}}' "${cid#*://}"
}

# evict POD asks the API server to evict POD (what kubectl drain does).
evict() {
	kctl create --raw "/api/v1/namespaces/$NS/pods/$1/eviction" -f - <<EOF
{"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": "$1", "namespace": "$NS"}}
EOF
}

# Admin API ------------------------------------------------------------------------

pf_stop() {
	if [ -n "$PF_PID" ]; then
		kill "$PF_PID" 2>/dev/null || true
		wait "$PF_PID" 2>/dev/null || true
		PF_PID=''
	fi
}

# pf_start POD (re)starts the port-forward to the admin port of POD. It
# fails if kubectl could not listen on 127.0.0.1:ADMIN_LOCAL_PORT: another
# process on that port (another cluster's port-forward) would answer in its
# place.
pf_start() {
	pf_stop
	(
		close_session_fds
		exec kubectl --context "$KUBE_CONTEXT" -n "$NS" port-forward "pod/$1" "$ADMIN_LOCAL_PORT:9495"
	) >"$E2E_WORK/port-forward.log" 2>&1 &
	PF_PID=$!
	if ! wait_for 30 "kubectl port-forward to listen on 127.0.0.1:$ADMIN_LOCAL_PORT (set ADMIN_LOCAL_PORT to a free port)" \
		grep -qF "Forwarding from 127.0.0.1:$ADMIN_LOCAL_PORT " "$E2E_WORK/port-forward.log" ||
		! wait_for 30 "the admin API of $1 through kubectl port-forward" curl -fsS "$ADMIN_URL/healthz"; then
		indent "$E2E_WORK/port-forward.log"
		return 1
	fi
}

# is_leader_metric prints the value of quackmux_is_leader of the pod behind the
# port-forward.
is_leader_metric() {
	curl -fsS "$ADMIN_URL/metrics" 2>/dev/null | awk '$1 == "quackmux_is_leader" { print $2 }'
}

# leader_label_metric prints quackmux_leader_label of the pod behind the
# port-forward.
leader_label_metric() {
	curl -fsS "$ADMIN_URL/metrics" 2>/dev/null | awk '$1 == "quackmux_leader_label" { print $2 }'
}

# Service endpoints during a handover -----------------------------------------------

# ms prints the time in milliseconds (seconds * 1000 where date lacks %N).
ms() {
	local t
	t=$(date +%s%3N)
	case $t in *N) echo $(($(date +%s) * 1000)) ;; *) echo "$t" ;; esac
}

# gap_watch_start NAME samples the number of serving endpoints of the Service
# (serving_endpoints) about five times a second until gap_watch_stop. A
# sample that fails (an API server hiccup) is skipped, not counted as a gap.
gap_watch_start() {
	local out=$E2E_WORK/gap-$1.txt eps
	gap_watch_kill
	: >"$out"
	(
		close_session_fds
		while :; do
			if eps=$(serving_endpoints 2>/dev/null); then
				printf '%s %s\n' "$(ms)" "$(nlines "$eps")"
			fi
			sleep 0.2
		done
	) >>"$out" 2>/dev/null &
	GAP_PID=$!
}

gap_watch_kill() {
	if [ -n "$GAP_PID" ]; then
		kill "$GAP_PID" 2>/dev/null || true
		wait "$GAP_PID" 2>/dev/null || true
		GAP_PID=''
	fi
}

# gap_watch_stop NAME stops the sampling and sets GAP to the longest time in
# seconds (one decimal) in which the Service had no serving endpoint, from
# the first sample without one to the next sample with one (or the last
# sample).
gap_watch_stop() {
	gap_watch_kill
	GAP=$(awk '$2 == 0 && !s { s = $1 } $2 != 0 && s { if ($1 - s > m) m = $1 - s; s = 0 } { last = $1 }
		END { if (s && last - s > m) m = last - s; printf "%.1f\n", m / 1000 }' "$E2E_WORK/gap-$1.txt")
}

# expect_gap NAME DESCRIPTION: the Service lacked a serving endpoint for at
# most HA_GAP_SECONDS.
expect_gap() {
	gap_watch_stop "$1"
	if awk -v g="$GAP" -v max="$HA_GAP_SECONDS" 'BEGIN { exit !(g <= max) }'; then
		ok "$2: the Service had no serving endpoint for ${GAP}s (at most ${HA_GAP_SECONDS}s, $(wc -l <"$E2E_WORK/gap-$1.txt" | tr -d ' ') samples)"
		return 0
	fi
	bad "$2: the Service had no serving endpoint for ${GAP}s (at most ${HA_GAP_SECONDS}s)"
	return 1
}

# log_events FILE prints "TIME MESSAGE" for the leadership and shutdown events
# in a gateway log (JSON lines).
log_events() {
	grep -E '"msg":"(shutting down|became leader|stopped leading|stopped campaigning|lost leadership|gateway ready|labelled this pod as the leader|handing over: the successor serves|no other gateway serves within ha.handoverTimeout[^"]*|the leader label is absent from this pod|closing the Quack listener)"' "$1" |
		sed -n 's/.*"time":"\([^"]*\)".*"msg":"\([^"]*\)".*/\1 \2/p'
}

# expect_before FILE FIRST SECOND DESCRIPTION: the first line of FILE that
# contains FIRST comes before the first one that contains SECOND.
expect_before() {
	local a b
	a=$(grep -nF -- "$2" "$1" | head -n 1 | cut -d: -f1)
	b=$(grep -nF -- "$3" "$1" | head -n 1 | cut -d: -f1)
	if [ -n "$a" ] && [ -n "$b" ] && [ "$a" -lt "$b" ]; then
		ok "$4"
		return 0
	fi
	bad "$4: '$2' (line ${a:-none}) does not come before '$3' (line ${b:-none})"
	return 1
}

# log_seconds FILE MESSAGE prints the time of day in seconds, with the
# fraction of the log, of the first line of FILE (a gateway log in JSON)
# with the message MESSAGE; nothing if there is none.
log_seconds() {
	grep -F "\"msg\":\"$2\"" "$1" | head -n 1 |
		sed -n 's/.*"time":"[0-9-]*T\([0-9]*\):\([0-9]*\):\([0-9.]*\)[^"]*".*/\1 \2 \3/p' |
		awk '{ printf "%.6f\n", $1 * 3600 + $2 * 60 + $3 }'
}

# expect_deregistration FILE DESCRIPTION: the log of a leader that shut down
# (FILE) shows that it kept its Quack listener open for at least
# HA_DEREGISTRATION_SECONDS after it removed its label. Until kube-proxy has
# caught up, new connections still go to the old pod, which relays their
# requests to its successor; without the delay they would hang in connect
# once it is gone (docs/design.md, "Geordnete Übergabe").
expect_deregistration() {
	local removed closed d
	removed=$(log_seconds "$1" "the leader label is absent from this pod")
	closed=$(log_seconds "$1" "closing the Quack listener")
	if [ -z "$removed" ] || [ -z "$closed" ]; then
		bad "$2: the log lacks the removal of the label (${removed:-missing}) or the closing of the Quack listener (${closed:-missing})"
		return 1
	fi
	d=$(awk -v a="$removed" -v b="$closed" 'BEGIN { d = b - a; if (d < 0) d += 86400; printf "%.3f\n", d }')
	if awk -v d="$d" -v min="$HA_DEREGISTRATION_SECONDS" 'BEGIN { exit !(d >= min) }'; then
		ok "$2 closed its Quack listener ${d}s after it removed its label (ha.deregistrationDelay ${HA_DEREGISTRATION_SECONDS}s)"
		return 0
	fi
	bad "$2 closed its Quack listener ${d}s after it removed its label, before ha.deregistrationDelay (${HA_DEREGISTRATION_SECONDS}s) was over"
	return 1
}

# expect_handover FILE DESCRIPTION: the log of a leader that shut down (FILE)
# shows the make-before-break order: it released the lease, kept its label
# until its successor served, removed it, and closed its Quack listener
# ha.deregistrationDelay after that (expect_deregistration).
expect_handover() {
	expect_before "$1" '"msg":"stopped leading"' '"msg":"handing over: the successor serves"' \
		"$2 released the lease before its successor served" || return 1
	expect_before "$1" '"msg":"handing over: the successor serves"' '"msg":"the leader label is absent from this pod"' \
		"$2 kept its label until its successor served" || return 1
	expect_deregistration "$1" "$2"
}

# log_follow POD FILE streams the log of POD to FILE from now on, until
# log_stop (or the end of the pod).
log_follow() {
	log_stop
	(
		close_session_fds
		exec kubectl --context "$KUBE_CONTEXT" -n "$NS" logs -f "pod/$1" --since=5s
	) >"$2" 2>&1 &
	LOG_PID=$!
}

log_stop() {
	if [ -n "$LOG_PID" ]; then
		kill "$LOG_PID" 2>/dev/null || true
		wait "$LOG_PID" 2>/dev/null || true
		LOG_PID=''
	fi
}

# closed_listener FILE succeeds once the gateway log FILE says that the Quack
# listener closes.
closed_listener() { grep -qF '"msg":"closing the Quack listener"' "$1"; }

# Clients ----------------------------------------------------------------------------

# open_client ID [HEARTBEAT_TIMEOUT] starts a DuckDB CLI in the client pod and
# attaches the gateway as "remote" with share level USER.
open_client() {
	session_start "$1" "${CLIENT_CMD[@]}" || return 1
	CLIENTS_OPEN="$CLIENTS_OPEN $1"
	session_send "$1" "$(client_preamble)
CREATE SECRET (TYPE quack, TOKEN '$CLIENT_TOKEN?share_level=user', SCOPE '$QUACK_URI');
ATTACH '$QUACK_URI' AS remote (DISABLE_SSL true${2:+, HEARTBEAT_TIMEOUT $2});
SELECT '$1-attached=' || x AS result FROM remote.query('SELECT ''ok'' AS x');" || return 1
	session_wait "$1" "$1-attached=ok" "$ATTACH_TIMEOUT"
}

# expect_attached ID TAG [ATTEMPTS]: client ID still reaches the table ha_t
# on its engine through its attachment. The query goes through
# remote.query(): the client caches the catalog of an attachment, and c2
# attached before c1 created the table. A request in flight during a
# failover that is not orderly (a frozen leader, h3) may fail (the client
# then gets an error, never a second execution); such a query is repeated,
# with a warning, up to ATTEMPTS times in all (default 3). After an orderly
# handover the first attempt must work (ATTEMPTS 1).
expect_attached() {
	local id=$1 tag=$2 max=${3:-3} attempt=1 log=$E2E_WORK/$1.log
	while :; do
		session_send "$id" "SELECT '$tag-$attempt=' || x AS result FROM remote.query('SELECT x FROM ha_t');
SELECT '$tag-done-$attempt' AS result;" || return 1
		session_wait "$id" "$tag-done-$attempt" 120 '' || return 1
		if grep -qF -- "$tag-$attempt=42" "$log"; then break; fi
		if [ "$attempt" -ge "$max" ]; then
			bad "client $id cannot use its attachment any more (attempt $attempt of $max):"
			session_output "$id" | indent
			return 1
		fi
		warn "query $attempt of client $id failed, retrying:"
		session_output "$id" | indent
		eval "ERRORS_$id=1"
		attempt=$((attempt + 1))
		sleep 3
	done
	ok "client $id still uses its attachment ($tag)"
}

# expect_both_attached TAG [ATTEMPTS] (see expect_attached)
expect_both_attached() {
	expect_attached c1 "$1-c1" "${2:-3}" || return 1
	expect_attached c2 "$1-c2" "${2:-3}"
}

# Load during a handover --------------------------------------------------------------

# load_start ID TAG makes client ID query without a pause, from a background
# loop, until load_stop: one query through its attachment at a time, the
# next as soon as the previous one answered (TAG-N=42) or failed (a line
# with "Error"), at most 60 s each. The loop writes "N MILLISECONDS RESULT"
# per query to E2E_WORK/TAG.load (RESULT: ok, error or timeout); it ends at
# the first timeout. Nothing else may write to ID meanwhile.
load_start() {
	local id=$1 tag=$2
	LOAD_ID=$id LOAD_TAG=$tag
	LOAD_OFF=$(wc -c <"$E2E_WORK/$id.log" | tr -d ' ')
	rm -f "$E2E_WORK/$tag.stop"
	: >"$E2E_WORK/$tag.load"
	(
		close_session_fds
		log=$E2E_WORK/$id.log
		exec 3>"$E2E_WORK/$id.fifo"
		n=0
		while [ ! -e "$E2E_WORK/$tag.stop" ]; do
			n=$((n + 1))
			errors=$(grep -c Error "$log" || true)
			start=$(ms)
			printf "SELECT '%s-%d=' || x AS result FROM remote.query('SELECT 42 AS x');\n" "$tag" "$n" >&3 || exit 1
			result=timeout
			while [ $(($(ms) - start)) -lt 60000 ]; do
				if grep -qF -- "$tag-$n=42" "$log"; then
					result=ok
					break
				fi
				if [ "$(grep -c Error "$log" || true)" != "$errors" ]; then
					result=error
					break
				fi
				sleep 0.05
			done
			printf '%d %d %s\n' "$n" $(($(ms) - start)) "$result" >>"$E2E_WORK/$tag.load"
			[ "$result" != timeout ] || exit 1
		done
	) >/dev/null 2>&1 &
	LOAD_PID=$!
}

load_kill() {
	if [ -n "$LOAD_PID" ]; then
		touch "$E2E_WORK/$LOAD_TAG.stop" 2>/dev/null || true
		kill "$LOAD_PID" 2>/dev/null || true
		wait "$LOAD_PID" 2>/dev/null || true
		LOAD_PID=''
	fi
}

# load_stop DESCRIPTION ends the loop of load_start after its current query
# and checks that every query of it answered, without an error.
load_stop() {
	local file=$E2E_WORK/$LOAD_TAG.load total failed max
	touch "$E2E_WORK/$LOAD_TAG.stop"
	wait "$LOAD_PID" 2>/dev/null || true
	LOAD_PID=''
	total=$(wc -l <"$file" | tr -d ' ')
	failed=$(awk '$3 != "ok"' "$file" | wc -l | tr -d ' ')
	max=$(awk '$2 > m { m = $2 } END { printf "%.1f\n", m / 1000 }' "$file")
	if [ "$total" -gt 0 ] && [ "$failed" = 0 ]; then
		ok "$1: client $LOAD_ID ran $total queries without a pause, all answered without an error (the slowest in ${max}s)"
		return 0
	fi
	bad "$1: $failed of $total queries of client $LOAD_ID failed or hung:"
	awk '$3 != "ok"' "$file" | head -n 10 | indent
	tail -c +$((LOAD_OFF + 1)) "$E2E_WORK/$LOAD_ID.log" | grep -F Error | head -n 10 | indent
	return 1
}

# expect_adopted DESCRIPTION: the gateway behind the port-forward knows both
# sessions of the clients, adopted, on ENGINE_POD.
expect_adopted() {
	local list=$E2E_WORK/sessions.json
	api GET "$ADMIN_URL" "/api/v1/sessions?user=$HA_USER" "$list"
	if [ "$HTTP_STATUS" != 200 ]; then
		bad "$1: GET /api/v1/sessions answered HTTP $HTTP_STATUS"
		indent "$list"
		return 1
	fi
	expect_eq "$(json_value "$list" count)" 2 "$1: both sessions are open" || {
		indent "$list"
		return 1
	}
	expect_eq "$(json_count "$list" adopted true)" 2 "$1: both sessions are adopted" || return 1
	expect_eq "$(json_count "$list" engineId "\"$ENGINE_POD\"")" 2 "$1: both run on engine pod $ENGINE_POD" || return 1
}

# close_clients detaches every client and ends its CLI. A client that does
# not end cleanly fails the run ("detach"), for instance because its DETACH
# hangs: a heartbeat that hangs in connect to a pod that is gone blocks it.
close_clients() {
	local id rc
	[ -n "$CLIENTS_OPEN" ] || return 0
	step "detach the clients"
	for id in $CLIENTS_OPEN; do
		rc=0
		session_send "$id" "DETACH remote;
SELECT '$id-detached' AS result;" && session_wait "$id" "$id-detached" 60 '' || rc=1
		session_end "$id" || [ -n "$(eval "printf '%s' \"\${ERRORS_$id:-}\"")" ] || rc=1
		if [ "$rc" = 0 ]; then
			ok "client $id detached and ended cleanly"
		else
			bad "client $id did not end cleanly"
			case " $SCENARIOS_FAILED " in *" detach "*) ;; *) SCENARIOS_FAILED="$SCENARIOS_FAILED detach" ;; esac
		fi
	done
	CLIENTS_OPEN=''
}

# expect_follower_relays POD: a client that connects to POD directly, not
# through the Service, is served all the same: the follower relays its
# requests to the leader (one hop), which serves them. The client uses share
# level CONNECTION, so that its engine goes with its DETACH and the later
# scenarios find only the engine of the USER sessions.
expect_follower_relays() {
	local ip log=$E2E_WORK/cf.log
	ip=$(pod_ip "$1") || return 1
	session_start cf "${CLIENT_CMD[@]}" || return 1
	session_send cf "$(client_preamble)
CREATE SECRET (TYPE quack, TOKEN '$CLIENT_TOKEN?share_level=connection', SCOPE 'quack:$ip:9494');
ATTACH 'quack:$ip:9494' AS direct (DISABLE_SSL true);
SELECT 'cf-result=' || x AS result FROM direct.query('SELECT 42 AS x');
DETACH direct;
SELECT 'cf-done' AS result;" || return 1
	session_wait cf cf-done "$ATTACH_TIMEOUT" '' || return 1
	session_end cf || true
	expect_output "$log" "cf-result=42" "a client that connects to the follower $1 directly gets its answer, from the leader" || {
		indent "$log"
		return 1
	}
}

# Switching overlays -------------------------------------------------------------

switch_to_ha() {
	kctl -n "$NS" scale "deployment/$DEPLOY" --replicas=0 >/dev/null || return 1
	wait_for 120 "the running gateway to stop" no_gateway_pods || return 1
	SWITCHED=1
	if ! kctl apply -k "$HA_DIR" >"$E2E_WORK/apply.log" 2>&1; then
		indent "$E2E_WORK/apply.log"
		return 1
	fi
}

restore_dev() {
	step "back to the dev overlay"
	kctl -n "$NS" scale "deployment/$DEPLOY" --replicas=0 >/dev/null || return 1
	wait_for 120 "the HA gateway pods to stop" no_gateway_pods || return 1
	kctl -n "$NS" delete poddisruptionbudget "$DEPLOY" --ignore-not-found >/dev/null || return 1
	kctl apply -k "$DEV_OVERLAY_DIR" >/dev/null || return 1
	kctl -n "$NS" rollout status "deployment/$DEPLOY" --timeout=180s >/dev/null || return 1
	# kubectl apply drops what only the HA overlay applied, such as the
	# leader label in the selector of the Service: the gateway of the dev
	# overlay does not label its pod.
	if [ -n "$(kctl -n "$NS" get service "$SVC" -o go-template="{{index .spec.selector \"$LEADER_LABEL\"}}" 2>/dev/null |
		sed 's/<no value>//')" ]; then
		bad "service/$SVC still selects $LEADER_LABEL"
		return 1
	fi
	ok "deployment/$DEPLOY runs the dev overlay again"
	remove_generated
}

# has_hash_suffix NAME succeeds if NAME ends in the content hash kustomize
# appends to generated ConfigMaps and Secrets ("-" and ten characters of its
# alphabet).
has_hash_suffix() { printf '%s\n' "$1" | grep -Eq -- '-[2456789bcdfghkmt]{10}$'; }

# remove_generated deletes the ConfigMaps and Secrets that the generated
# overlay created and the dev overlay does not use: the hash-suffixed ones of
# the HA render (the HA configuration, the fresh secrets) that are neither
# part of the dev render nor named by a Deployment or pod of their
# namespace. Objects without a suffix (quackmux-users, which both overlays
# write) and everything the dev overlay renders or references stay.
remove_generated() {
	local kind ns name res refs removed='' kept=''
	while read -r kind ns name; do
		case $kind in
		ConfigMap) res=configmap ;;
		Secret) res=secret ;;
		*) continue ;;
		esac
		has_hash_suffix "$name" || continue
		if printf '%s\n' "$DEV_OBJECTS" | grep -qxF -- "$kind $ns $name"; then continue; fi
		[ "$ns" != - ] || ns=$NS
		refs=$(kctl -n "$ns" get deployments,pods -o json) || return 1
		case $refs in
		*"\"$name\""*)
			kept="$kept $res/$name"
			continue
			;;
		esac
		kctl -n "$ns" delete "$res" "$name" --ignore-not-found >/dev/null || return 1
		removed="$removed $res/$name"
	done <<GENERATED
$HA_OBJECTS
GENERATED
	ok "deleted what only the generated overlay used:${removed:- nothing}"
	if [ -n "$kept" ]; then warn "kept, still named by a Deployment or pod:$kept"; fi
}

# Cleanup ----------------------------------------------------------------------------

ha_diagnostics() {
	local p
	step "diagnostics (namespace $NS)"
	kctl -n "$NS" get pods -o wide >&2 || true
	kctl -n "$NS" get lease "$HA_LEASE" -o yaml 2>/dev/null | grep -E 'holderIdentity|renewTime|leaseTransitions' >&2 || true
	say "recent events:"
	kctl -n "$NS" get events --sort-by=.lastTimestamp 2>/dev/null | tail -n 25 >&2 || true
	for p in $(gateway_pods 2>/dev/null); do
		say "log of $p (last 60 lines, and of its previous container if any):"
		kctl -n "$NS" logs "$p" --previous --tail=60 >&2 2>/dev/null || true
		kctl -n "$NS" logs "$p" --tail=60 >&2 || true
	done
}

cleanup() {
	local rc=$?
	trap - EXIT
	gap_watch_kill
	load_kill
	key_watch_stop
	log_stop
	if [ -n "$FROZEN_PID" ]; then
		docker exec "$FROZEN_NODE" kill -CONT "$FROZEN_PID" 2>/dev/null || true
	fi
	if [ "$rc" -ne 0 ]; then ha_diagnostics; fi
	session_kill_all
	if [ -n "$ENGINE_POD" ]; then
		kctl -n "$NS" delete pod "$ENGINE_POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	fi
	if [ -n "$XS_POD" ]; then
		kctl -n "$NS" delete pod "$XS_POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	fi
	if [ -n "$HA_PERSISTENT" ]; then cleanup_persistent; fi
	pf_stop
	kctl -n "$NS" delete pod "$CLIENT_POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	if [ -n "$SWITCHED" ] && [ -z "${KEEP_HA:-}" ]; then
		restore_dev || rc=1
	fi
	if [ -n "$BROKEN_CONFIG" ] && [ -z "${KEEP_HA:-}" ]; then
		kctl -n "$NS" delete configmap "$BROKEN_CONFIG" --ignore-not-found >/dev/null 2>&1 || rc=1
	fi
	if [ -z "${KEEP_HA:-}" ]; then rm -rf "$HA_WORK"; fi
	rm -rf "$E2E_WORK"
	exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

scenario_failed_hook() {
	local f
	load_kill
	# A scenario that failed while a gateway was frozen resumes it: the
	# clients' keep-alive connections to it would hang in the steps after it
	# (such as the final DETACH) until its liveness probe restarts it.
	if [ -n "$FROZEN_PID" ]; then
		say "  kill -CONT $FROZEN_PID: resuming the gateway the failed scenario froze"
		docker exec "$FROZEN_NODE" kill -CONT "$FROZEN_PID" 2>/dev/null || true
		FROZEN_NODE='' FROZEN_PID=''
	fi
	for f in "$E2E_WORK"/c*.log; do
		if [ -f "$f" ]; then
			say "  client output ($(basename "$f")):"
			indent "$f"
		fi
	done
}

# Scenarios ----------------------------------------------------------------------------

# h1: two replicas, both ready; the leader alone carries the label and is the
# endpoint of the Service (deploy/kubernetes/README.md, "Hochverfügbarkeit").
# A client that reaches the follower (here: by its pod IP) is served by the
# leader through it.
scenario_election() {
	local readyz=$E2E_WORK/h1-readyz.txt
	if ! kctl -n "$NS" rollout status "deployment/$DEPLOY" --timeout=180s >/dev/null; then
		bad "kubectl rollout status does not report success"
		return 1
	fi
	ok "kubectl rollout status reports success"
	wait_for 60 "two ready replicas, one of them the labelled leader" one_leader || return 1
	ok "two ready replicas: $LEADER holds lease $HA_LEASE, carries $LEADER_LABEL and is the only endpoint of service/$SVC; $FOLLOWER follows"
	expect_eq "$(deployment_counts)" "2 2 2" "the Deployment shows UP-TO-DATE 2, AVAILABLE 2" || return 1
	expect_eq "$(deletion_cost "$LEADER")" 100 "the leader's pod has the deletion cost 100" || return 1
	expect_eq "$(deletion_cost "$FOLLOWER")" "" "the follower's pod has no deletion cost" || return 1
	pf_start "$FOLLOWER" || return 1
	api GET "$ADMIN_URL" /readyz "$readyz"
	expect_eq "$HTTP_STATUS" 200 "the follower passes its readiness probe" || return 1
	expect_eq "$(is_leader_metric)" 0 "the follower reports quackmux_is_leader 0" || return 1
	expect_eq "$(leader_label_metric)" 0 "the follower reports quackmux_leader_label 0" || return 1
	expect_follower_relays "$FOLLOWER" || return 1
	expect_ge "$(metric_sum "$ADMIN_URL" quackmux_requests_total 'outcome="relayed"')" 3 \
		"the follower counts the requests it relayed as outcome relayed" || return 1
	expect_eq "$(metric_sum "$ADMIN_URL" quackmux_requests_total 'outcome="not_leader"')" 0 \
		"the follower refused no request (outcome not_leader)" || return 1
	pf_start "$LEADER" || return 1
	expect_eq "$(is_leader_metric)" 1 "the leader reports quackmux_is_leader 1" || return 1
	expect_eq "$(leader_label_metric)" 1 "the leader reports quackmux_leader_label 1" || return 1
}

# h2: deleting the leader pod (SIGTERM) releases the lease; the waiting
# follower takes over within seconds (the pod that replaces the deleted one
# campaigns only after 3 x ha.retryPeriod) and adopts the sessions of both
# clients. Make before break: the old leader keeps its label and stays ready
# until its successor serves, relays what reaches it until then, and only
# then leaves the Service. Client c1 queries throughout and sees no error;
# c2, idle with a short heartbeat timeout, works at the first attempt
# afterwards.
scenario_delete_leader() {
	local before=$E2E_WORK/h2.before old follower start took transitions
	engine_pods >"$before" || return 1
	one_leader || {
		bad "no single leader"
		return 1
	}
	pf_start "$LEADER" || return 1
	open_client c1 || return 1
	open_client c2 5 || return 1
	session_send c1 "CREATE OR REPLACE TABLE remote.ha_t AS SELECT 42 AS x;
SELECT 'c1-created' AS result;" || return 1
	session_wait c1 c1-created 60 || return 1
	ENGINE_POD=$(new_pods "$before")
	expect_eq "$(nlines "$ENGINE_POD")" 1 "both USER sessions got one engine pod ($ENGINE_POD)" || return 1
	expect_both_attached h2-before || return 1
	expect_sessions "$ADMIN_URL" "$HA_USER" 2 "the leader lists both sessions" || return 1
	old=$LEADER follower=$FOLLOWER transitions=$(lease_transitions)
	log_follow "$old" "$E2E_WORK/h2-old.log"
	gap_watch_start h2
	load_start c1 h2load
	sleep 3
	say "  kubectl delete pod $old (the leader) at $(date -u +%H:%M:%S)"
	start=$(now)
	kctl -n "$NS" delete pod "$old" --wait=false >/dev/null || return 1
	wait_for 60 "another replica to take over" leader_other_than "$old" || return 1
	took=$(($(now) - start))
	wait_for 60 "the old leader to close its Quack listener" closed_listener "$E2E_WORK/h2-old.log" || true
	sleep 3
	load_stop "deleting the leader" || return 1
	expect_gap h2 "deleting the leader" || return 1
	log_stop
	kctl -n "$NS" logs "$NEW_LEADER" --since=2m >"$E2E_WORK/h2-new.log" 2>&1 || true
	say "  old leader: $(log_events "$E2E_WORK/h2-old.log" | tr '\n' ';')"
	say "  new leader: $(log_events "$E2E_WORK/h2-new.log" | tr '\n' ';')"
	if [ "$took" -gt "$HA_HANDOVER_SECONDS" ]; then
		bad "$NEW_LEADER leads only ${took}s after the delete (at most ${HA_HANDOVER_SECONDS}s): the old leader did not release the lease"
		return 1
	fi
	ok "$NEW_LEADER leads ${took}s after the delete: the old leader released the lease"
	expect_handover "$E2E_WORK/h2-old.log" "the old leader" || return 1
	expect_eq "$NEW_LEADER" "$follower" "the waiting follower took over, not the pod that replaces the deleted one" || return 1
	expect_eq "$(lease_transitions)" $((transitions + 1)) "the lease changed hands once" || return 1
	wait_for 120 "two replicas with one leader again" one_leader || return 1
	ok "the Deployment replaced $old; $LEADER leads, $FOLLOWER follows"
	expect_both_attached h2-after 1 || return 1
	pf_start "$LEADER" || return 1
	expect_adopted "the new leader $LEADER" || return 1
}

# h3: a leader that freezes (SIGSTOP, like a stalled node or VM) cannot renew
# its lease; the follower takes over once the lease expires. When the old
# leader resumes, its sessions look expired to it (no heartbeat for longer
# than the session lease of client c2): it must step down without closing
# them, since the new leader serves them. No query runs during the freeze: a
# client may still hold a keep-alive connection to the frozen pod, on which a
# request would wait for the resume.
scenario_frozen_leader() {
	local frozen takeover node pid start restarts log=$E2E_WORK/h3-resumed.log
	one_leader || {
		bad "no single leader"
		return 1
	}
	frozen=$LEADER takeover=$FOLLOWER
	node=$(kctl -n "$NS" get pod "$frozen" -o jsonpath='{.spec.nodeName}') || return 1
	if ! pid=$(node_pid "$frozen" "$node"); then
		bad "cannot find the gateway process of $frozen on the kind node $node (docker exec $node crictl inspect)"
		return 1
	fi
	restarts=$(restart_count "$frozen")
	expect_both_attached h3-before || return 1
	say "  kill -STOP $pid on node $node (gateway $frozen) for ${HA_FREEZE_SECONDS}s"
	start=$(now)
	docker exec "$node" kill -STOP "$pid" || return 1
	FROZEN_NODE=$node FROZEN_PID=$pid
	wait_for 90 "$FOLLOWER to take over the lease" leader_is "$FOLLOWER" || return 1
	ok "$FOLLOWER leads $(($(now) - start))s after the freeze (ha.leaseDuration 15s) and is the only endpoint of service/$SVC"
	wait_for 15 "the new leader to remove $LEADER_LABEL from the frozen $frozen" unlabelled "$frozen" || return 1
	ok "the new leader removed $LEADER_LABEL from the frozen pod $frozen"
	pf_start "$FOLLOWER" || return 1
	say "  sessions the new leader has adopted during the freeze: $(session_count "$ADMIN_URL" "$HA_USER" || echo '?')"
	sleep_until $((start + HA_FREEZE_SECONDS))
	say "  kill -CONT $pid: $frozen resumes after $(($(now) - start))s"
	docker exec "$node" kill -CONT "$pid" || return 1
	FROZEN_NODE='' FROZEN_PID=''
	wait_for 60 "$frozen to step down and restart as a ready follower" restarted_follower "$frozen" "$restarts" || return 1
	kctl -n "$NS" logs "$frozen" --previous >"$log" 2>&1 || true
	expect_output "$log" "lost leadership" "the resumed gateway noticed that it lost the lease" || return 1
	if grep -F '"msg":"session closed"' "$log" | grep -qF "$HA_USER"; then
		bad "the resumed gateway closed sessions that the new leader serves:"
		grep -F '"msg":"session closed"' "$log" | indent
		return 1
	fi
	ok "the resumed gateway closed no session"
	# Give damage, if any, time to show: a DISCONNECT from the old leader would
	# end the connections on the engine.
	sleep 5
	expect_both_attached h3-after || return 1
	wait_for 60 "two replicas with one leader" one_leader || return 1
	expect_eq "$LEADER" "$takeover" "$takeover still leads: the resumed gateway left the lease alone" || return 1
	pf_start "$LEADER" || return 1
	expect_adopted "the leader $LEADER after the resume" || return 1
}

# h4: a rollout needs no help: it starts a new pod, removes the old follower
# (the leader's pod has a higher deletion cost), starts the second new pod and
# only then removes the old leader, which hands over to a new pod. The lease
# changes hands exactly once (deploy/kubernetes/README.md, "Rollout").
scenario_rollout() {
	local old_leader old_follower old_hash transitions start
	one_leader || {
		bad "no single leader"
		return 1
	}
	old_leader=$LEADER old_follower=$FOLLOWER old_hash=$(template_hash "$LEADER") transitions=$(lease_transitions)
	log_follow "$old_leader" "$E2E_WORK/h4-old.log"
	gap_watch_start h4
	load_start c1 h4load
	sleep 3
	say "  kubectl rollout restart deployment/$DEPLOY"
	start=$(now)
	kctl -n "$NS" rollout restart "deployment/$DEPLOY" >/dev/null || return 1
	if ! kctl -n "$NS" rollout status "deployment/$DEPLOY" --timeout=300s >/dev/null; then
		bad "kubectl rollout status does not report success"
		return 1
	fi
	ok "kubectl rollout status reports success after $(($(now) - start))s, without a manual failover"
	wait_for 60 "two ready replicas of the new template, one of them the leader" rollout_done || return 1
	# The old leader drains and keeps answering for a few seconds after it
	# left the Service (kubectl rollout status does not wait for that).
	wait_for 60 "the old leader $old_leader to go" pod_gone "$old_leader" || return 1
	wait_for 60 "the old follower $old_follower to go" pod_gone "$old_follower" || return 1
	sleep 3
	load_stop "the rollout" || return 1
	expect_gap h4 "the rollout" || return 1
	wait_for 10 "the log of the old leader to end" closed_listener "$E2E_WORK/h4-old.log" || true
	log_stop
	say "  old leader: $(log_events "$E2E_WORK/h4-old.log" | tr '\n' ';')"
	expect_handover "$E2E_WORK/h4-old.log" "the old leader $old_leader" || return 1
	if [ "$(template_hash "$LEADER")" = "$old_hash" ]; then
		bad "the leader $LEADER still runs the old template"
		return 1
	fi
	ok "$LEADER (new template) leads, $FOLLOWER follows"
	expect_eq "$(lease_transitions)" $((transitions + 1)) "the lease changed hands exactly once" || return 1
	expect_both_attached h4-after 1 || return 1
	pf_start "$LEADER" || return 1
	expect_adopted "the leader $LEADER after the rollout" || return 1
}

# pod_ready POD prints the status of the Ready condition of POD (True or
# False).
pod_ready() { kctl -n "$NS" get pod "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}'; }

# break_lease_access SOURCE FILE NAMESPACE writes the configuration of the
# ConfigMap SOURCE to FILE with ha.namespace set to NAMESPACE.
break_lease_access() {
	kctl -n "$NS" get configmap "$1" -o go-template='{{index .data "config.yaml"}}' |
		awk -v ns="$3" '
			/^ha:[ \t]*$/ { print; print "  namespace: " ns; inha = 1; next }
			inha && /^[^ \t#]/ { inha = 0 }
			inha && /^[ \t]+namespace:/ { next }
			{ print }' >"$2" || return 1
	grep -qx "  namespace: $3" "$2"
}

# h4b: a rollout whose pods could never lead stalls. Its configuration moves
# the lease to a namespace in which the gateway has no Role (ha.namespace;
# the same happens when provider.kubernetes.namespace moves without its Role,
# deploy/kubernetes/README.md, "Konfiguration ändern"). The new pod refuses
# to start, so the rollout (maxUnavailable 0) keeps both old pods, and the
# old leader serves on without a handover. Applying the overlay again rolls
# back.
scenario_broken_rollout() {
	local live conf=$E2E_WORK/h4b-config.yaml ns=default old_leader old_follower transitions pod log=$E2E_WORK/h4b-new.log
	[ "$NS" != default ] || ns=kube-public
	one_leader || {
		bad "no single leader"
		return 1
	}
	old_leader=$LEADER old_follower=$FOLLOWER transitions=$(lease_transitions)
	live=$(kctl -n "$NS" get deployment "$DEPLOY" -o jsonpath='{.spec.template.spec.volumes[?(@.name=="config")].configMap.name}') || return 1
	if ! break_lease_access "$live" "$conf" "$ns"; then
		bad "cannot set ha.namespace in config.yaml of configmap/$live (no block 'ha:')"
		return 1
	fi
	BROKEN_CONFIG=quackmux-e2e-broken-$RUN_ID
	kctl -n "$NS" create configmap "$BROKEN_CONFIG" --from-file=config.yaml="$conf" >/dev/null || return 1
	say "  roll out a configuration that moves the lease to namespace $ns, where the gateway has no Role"
	kctl -n "$NS" patch deployment "$DEPLOY" \
		-p "{\"spec\":{\"template\":{\"spec\":{\"volumes\":[{\"name\":\"config\",\"configMap\":{\"name\":\"$BROKEN_CONFIG\"}}]}}}}" >/dev/null || return 1
	if kctl -n "$NS" rollout status "deployment/$DEPLOY" --timeout=30s >/dev/null 2>&1; then
		bad "kubectl rollout status reports success for pods that could never lead"
		return 1
	fi
	ok "kubectl rollout status does not report success (30s)"
	pod=$(gateway_pods | grep -vxF -e "$old_leader" -e "$old_follower" | head -n 1)
	if [ -z "$pod" ]; then
		bad "the rollout started no new pod"
		return 1
	fi
	{
		kctl -n "$NS" logs "$pod" --previous 2>/dev/null || true
		kctl -n "$NS" logs "$pod" 2>/dev/null || true
	} >"$log"
	expect_output "$log" "ha: this replica could never lead: the gateway may not get leases.coordination.k8s.io $ns/$HA_LEASE" \
		"the new pod $pod refuses to start: it may not use the lease in namespace $ns" || {
		indent "$log"
		return 1
	}
	expect_eq "$(pod_ready "$pod")" False "the new pod is not ready" || return 1
	expect_eq "$(deployment_counts)" "3 1 2" "the Deployment keeps both old replicas available (REPLICAS 3, UP-TO-DATE 1, AVAILABLE 2)" || return 1
	if ! leader_is "$old_leader" || [ "$(pod_ready "$old_follower")" != True ]; then
		bad "$old_leader does not lead any more, or $old_follower is not ready"
		return 1
	fi
	ok "$old_leader still leads and is the only endpoint of service/$SVC; $old_follower is ready"
	expect_eq "$(lease_transitions)" "$transitions" "the lease did not change hands" || return 1
	expect_both_attached h4b-stalled || return 1
	say "  kubectl apply -k (the generated overlay) rolls back"
	if ! kctl apply -k "$HA_DIR" >"$E2E_WORK/apply.log" 2>&1; then
		indent "$E2E_WORK/apply.log"
		return 1
	fi
	wait_for 120 "two ready replicas of the previous template" rollout_done || return 1
	expect_eq "$LEADER" "$old_leader" "after the rollback $old_leader still leads" || return 1
	expect_eq "$(lease_transitions)" "$transitions" "the lease did not change hands" || return 1
	kctl -n "$NS" delete configmap "$BROKEN_CONFIG" --ignore-not-found >/dev/null || return 1
	BROKEN_CONFIG=''
	expect_both_attached h4b-after || return 1
}

# h5: kubectl drain respects the PodDisruptionBudget (minAvailable 1). Both
# replicas are ready, so the leader may be evicted: it hands over to the
# follower like a deleted pod (h2). Right after that the follower is the only
# ready replica and may not be evicted, until the replacement pod is ready.
scenario_pdb() {
	local out=$E2E_WORK/h5-evict.txt rc old_leader old_follower
	one_leader || {
		bad "no single leader"
		return 1
	}
	old_leader=$LEADER old_follower=$FOLLOWER
	gap_watch_start h5
	load_start c1 h5load
	sleep 3
	rc=0
	evict "$old_leader" >"$out" 2>&1 || rc=$?
	expect_status "$rc" 0 "the leader $old_leader may be evicted while the follower is ready" || {
		indent "$out"
		return 1
	}
	rc=0
	evict "$old_follower" >"$out" 2>&1 || rc=$?
	expect_status "$rc" nonzero "the eviction of $old_follower, now the last ready replica, is refused" || return 1
	expect_output "$out" "disruption budget" "the PodDisruptionBudget refused it" || {
		indent "$out"
		return 1
	}
	wait_for 60 "$old_follower to take over" leader_is "$old_follower" || return 1
	wait_for 60 "the old leader $old_leader to go" pod_gone "$old_leader" || return 1
	sleep 3
	load_stop "evicting the leader" || return 1
	expect_gap h5 "evicting the leader" || return 1
	wait_for 120 "a ready replacement next to the new leader" one_leader || return 1
	ok "$LEADER leads, the replacement $FOLLOWER is ready"
	rc=0
	evict "$FOLLOWER" >"$out" 2>&1 || rc=$?
	expect_status "$rc" 0 "the follower $FOLLOWER may be evicted" || {
		indent "$out"
		return 1
	}
	wait_for 120 "a new follower" one_leader || return 1
	expect_both_attached h5-after 1 || return 1
	pf_start "$LEADER" || return 1
	expect_adopted "the leader $LEADER after the evictions" || return 1
}

# run_time FILE TAG prints the seconds of the "Run Time (s): real" line that
# the DuckDB CLI (.timer on) printed after the line with TAG in FILE.
run_time() {
	awk -v t="$2" 'index($0, t) { f = 1 } f && /^Run Time \(s\): real/ { print $5; exit }' "$1"
}

# h7: a query that runs for about HA_LONG_QUERY_SECONDS while the leader is
# deleted returns its full result: the old leader hands the Service over,
# but serves the request in flight to the end (server.drainTimeout counts
# from the close of its listener). The query counts the numbers below N
# with remainder 3 modulo 7 on the engine (remote.query); N comes from a
# shorter run of the same query.
scenario_long_query() {
	local old cal=1000000000 secs n want log=$E2E_WORK/c1.log start took
	one_leader || {
		bad "no single leader"
		return 1
	}
	old=$LEADER
	while :; do
		session_send c1 ".timer on
SELECT 'h7-cal-$cal=' || n AS result FROM remote.query('SELECT count(*) AS n FROM range($cal) t(i) WHERE i % 7 = 3');
.timer off
SELECT 'h7-cal-done-$cal' AS result;" || return 1
		session_wait c1 "h7-cal-done-$cal" 300 || return 1
		session_output c1 >"$E2E_WORK/h7-cal.txt"
		secs=$(run_time "$E2E_WORK/h7-cal.txt" "h7-cal-$cal=")
		if [ -z "$secs" ]; then
			bad "no run time for the calibration query:"
			indent "$E2E_WORK/h7-cal.txt"
			return 1
		fi
		if awk -v s="$secs" 'BEGIN { exit !(s >= 2) }' || [ "$cal" -ge 100000000000 ]; then break; fi
		cal=$((cal * 10))
	done
	n=$(awk -v c="$cal" -v s="$secs" -v t="$HA_LONG_QUERY_SECONDS" 'BEGIN { printf "%.0f\n", c * t / s }')
	want=$((n / 7 + (n % 7 > 3 ? 1 : 0)))
	say "  range($cal) took ${secs}s; range($n) should take about ${HA_LONG_QUERY_SECONDS}s"
	log_follow "$old" "$E2E_WORK/h7-old.log"
	start=$(now)
	session_send c1 "SELECT 'h7-long=' || n AS result FROM remote.query('SELECT count(*) AS n FROM range($n) t(i) WHERE i % 7 = 3');" || return 1
	sleep 10
	if grep -qF "h7-long=" "$log"; then
		bad "the long query ended within 10s; it should run for about ${HA_LONG_QUERY_SECONDS}s"
		return 1
	fi
	say "  kubectl delete pod $old (the leader) while the query runs, at $(date -u +%H:%M:%S)"
	kctl -n "$NS" delete pod "$old" --wait=false >/dev/null || return 1
	wait_for 60 "another replica to take over" leader_other_than "$old" || return 1
	session_wait c1 "h7-long=$want" $((HA_LONG_QUERY_SECONDS * 5)) || return 1
	took=$(($(now) - start))
	ok "the query returned its full result ($want) after ${took}s, across the handover to $NEW_LEADER"
	wait_for 60 "the old leader $old to go" pod_gone "$old" || return 1
	log_stop
	say "  old leader: $(log_events "$E2E_WORK/h7-old.log" | tr '\n' ';')"
	expect_handover "$E2E_WORK/h7-old.log" "the old leader $old" || return 1
	wait_for 120 "two replicas with one leader again" one_leader || return 1
	expect_both_attached h7-after 1 || return 1
}

# xs_pods prints the engine pods of profile xs (h8) that are not being
# deleted.
xs_pods() {
	kctl -n "$NS" get pods -l "$ENGINE_SELECTOR,quackmux.io/profile=xs" \
		-o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' |
		awk 'NF == 1 { print $1 }'
}

# h8: a client attaches with profile xs, whose engine does not run yet. While
# the engine starts, the leader is deleted: the handshake that waits for the
# engine gives up with the leadership and the old leader relays it to its
# successor, which takes over the starting engine (the engine key is the
# same). The client attaches, and there is never a second engine pod of the
# key.
scenario_attach_during_start() {
	local old log=$E2E_WORK/c8.log watch=$E2E_WORK/h8-watch.txt hash list=$E2E_WORK/h8-sessions.json
	one_leader || {
		bad "no single leader"
		return 1
	}
	if [ -n "$(xs_pods)" ]; then
		bad "an engine of profile xs runs already: $(xs_pods | tr '\n' ' ')"
		return 1
	fi
	old=$LEADER
	log_follow "$old" "$E2E_WORK/h8-old.log"
	session_start c8 "${CLIENT_CMD[@]}" || return 1
	CLIENTS_OPEN="$CLIENTS_OPEN c8"
	session_send c8 "$(client_preamble)
CREATE SECRET (TYPE quack, TOKEN '$CLIENT_TOKEN?share_level=user&profile=xs', SCOPE '$QUACK_URI');
ATTACH '$QUACK_URI' AS remote (DISABLE_SSL true);
SELECT 'c8-attached=' || x AS result FROM remote.query('SELECT ''ok'' AS x');" || return 1
	wait_for 60 "the leader to start an engine of profile xs" xs_pods_exist || return 1
	XS_POD=$(xs_pods | head -n 1)
	hash=$(key_hash_of "$XS_POD")
	if grep -qF "c8-attached=ok" "$log"; then
		bad "the client attached before the leader could be deleted (the engine started too fast)"
		return 1
	fi
	say "  kubectl delete pod $old (the leader) while engine $XS_POD starts, at $(date -u +%H:%M:%S)"
	kctl -n "$NS" delete pod "$old" --wait=false >/dev/null || return 1
	key_watch_start "$hash" "$watch" || return 1
	session_wait c8 "c8-attached=ok" "$ATTACH_TIMEOUT" || return 1
	ok "the client attached across the handover"
	wait_for 60 "another replica to take over" leader_other_than "$old" || return 1
	wait_for 60 "the old leader $old to go" pod_gone "$old" || return 1
	log_stop
	sleep 5
	expect_one_pod_at_a_time "$watch" "$hash" || return 1
	expect_eq "$(xs_pods)" "$XS_POD" "the engine that the old leader started serves the client" || return 1
	expect_output "$E2E_WORK/h8-old.log" "handshake relayed to the gateway that serves now" \
		"the old leader relayed the handshake to its successor" || {
		say "  old leader: $(log_events "$E2E_WORK/h8-old.log" | tr '\n' ';')"
		return 1
	}
	wait_for 120 "two replicas with one leader again" one_leader || return 1
	pf_start "$LEADER" || return 1
	api GET "$ADMIN_URL" "/api/v1/sessions?user=$HA_USER" "$list"
	expect_eq "$(json_count "$list" engineId "\"$XS_POD\"")" 1 "the leader $LEADER serves the session of the client on $XS_POD" || {
		indent "$list"
		return 1
	}
	expect_both_attached h8-after 1 || return 1
}

xs_pods_exist() { [ -n "$(xs_pods)" ]; }

# q1_done succeeds once client q1 of h6 attached or printed an error.
q1_done() { grep -qE 'q1-attached=ok|Error' "$E2E_WORK/q1.log"; }

# Persistence ------------------------------------------------------------------------

# start_persistent ID SUBDOMAIN [HOST:PORT] starts a client that attaches the
# profile "persistent" with SUBDOMAIN, through the Service or straight to
# HOST:PORT; session_wait ID ID-attached=ok waits for the attachment.
start_persistent() {
	local uri=quack:${3:-$SVC:$SVC_PORT}
	session_start "$1" "${CLIENT_CMD[@]}" || return 1
	session_send "$1" "$(client_preamble)
CREATE SECRET (TYPE quack, TOKEN '$CLIENT_TOKEN?share_level=user&profile=persistent&subdomain=$2', SCOPE '$uri');
ATTACH '$uri' AS remote (DISABLE_SSL true);
SELECT '$1-attached=' || x AS result FROM remote.query('SELECT ''ok'' AS x');"
}

# attach_persistent ID SUBDOMAIN attaches like start_persistent through the
# Service, right after a failover: the EndpointSlice may name the new leader
# before kube-proxy routes to it, and a connect in that gap fails with "Could
# not connect to server" without running anything (deploy/kubernetes/README.md,
# "Hochverfügbarkeit"). Such an ATTACH is retried; later waits on the session
# must not fail on the word Error of an earlier attempt.
attach_persistent() {
	local id=$1 attempt=1 uri=quack:$SVC:$SVC_PORT
	session_start "$id" "${CLIENT_CMD[@]}" || return 1
	session_send "$id" "$(client_preamble)
CREATE SECRET (TYPE quack, TOKEN '$CLIENT_TOKEN?share_level=user&profile=persistent&subdomain=$2', SCOPE '$uri');
SELECT '$id-secret' AS result;" || return 1
	session_wait "$id" "$id-secret" 60 || return 1
	while :; do
		session_send "$id" "ATTACH '$uri' AS remote (DISABLE_SSL true);
SELECT '$id-attached=' || x AS result FROM remote.query('SELECT ''ok'' AS x');
SELECT '$id-attach-$attempt' AS result;" || return 1
		session_wait "$id" "$id-attach-$attempt" "$ATTACH_TIMEOUT" '' || return 1
		if session_output "$id" | grep -qF -- "$id-attached=ok"; then
			return 0
		fi
		if [ "$attempt" -ge 5 ] || ! session_output "$id" | grep -qF -- "Could not connect to server"; then
			bad "session $id did not attach:"
			session_output "$id" | indent
			return 1
		fi
		warn "session $id: the Service does not route to the new leader yet (attempt $attempt); retrying"
		attempt=$((attempt + 1))
		sleep 2
	done
}

# persistent_engine SUBDOMAIN prints the engine pod of the key
# USER/HA_USER/SUBDOMAIN/persistent that is not being deleted.
persistent_engine() {
	kctl -n "$NS" get pods -l app.kubernetes.io/component=engine,quackmux.io/profile=persistent \
		-o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.annotations.quackmux\.io/key}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' |
		awk -v k="USER/$HA_USER/$1/persistent#0" '$2 == k && NF == 2 { print $1 }'
}

# routes_only_to POD succeeds when the Service has exactly one ready
# endpoint, POD.
routes_only_to() {
	[ "$(kctl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$SVC" \
		-o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}{.targetRef.name}{"\n"}{end}' | sort -u)" = "$1" ]
}

# cleanup_persistent deletes the persistent engine pods and the claims of
# this run (their keys contain the run id).
cleanup_persistent() {
	local p c
	for p in $(kctl -n "$NS" get pods -l app.kubernetes.io/component=engine,quackmux.io/profile=persistent \
		-o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.annotations.quackmux\.io/key}{"\n"}{end}' 2>/dev/null |
		awk -v id="$RUN_ID" 'index($2, id) { print $1 }' || true); do
		kctl -n "$NS" delete pod "$p" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	done
	for c in $(kctl -n "$NS" get pvc -l app.kubernetes.io/component=engine-data \
		-o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.annotations.quackmux\.io/key}{"\n"}{end}' 2>/dev/null |
		awk -v id="$RUN_ID" 'index($2, id) { print $1 }' || true); do
		kctl -n "$NS" delete pvc "$c" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	done
}

# h6: a key of the persistent profile through a frozen leader (see h3 and
# deploy/kubernetes/README.md, "Persistente Daten"). Its engine keeps
# running; the new leader adopts it and gives a new session of the key the
# same engine, and a watch on the key-hash label never sees a second pod of
# the key. A connect that reaches the frozen leader directly (by its pod IP),
# for a key without an engine (subdomain late), waits there. When the old
# leader resumes it notices the lost lease and hands over: it relays the
# connect to the new leader, which may start the engine of that key; the
# resumed gateway starts none itself (without a fresh lease no engine of a
# persistent key), and there is never more than one pod of the key. The
# client may attach, or fail afterwards: it keeps sending to the pod IP of
# a gateway that restarts. The volume API of a follower answers 503 (it
# knows no engines).
scenario_persistent_failover() {
	local frozen takeover node pid ip start restarts e claim hash attempt id late
	local out=$E2E_WORK/h6.json events=$E2E_WORK/h6.events log=$E2E_WORK/h6-resumed.log
	local takeover_log=$E2E_WORK/h6-takeover.log
	one_leader || {
		bad "no single leader"
		return 1
	}
	frozen=$LEADER takeover=$FOLLOWER
	pf_start "$frozen" || return 1
	start_persistent p1 default || return 1
	session_wait p1 p1-attached=ok "$ATTACH_TIMEOUT" || return 1
	e=$(persistent_engine default)
	claim=$(claim_of "$e")
	if [ -z "$e" ] || [ -z "$claim" ]; then
		bad "the persistent session has no engine with a data volume (engine '$e', claim '$claim')"
		return 1
	fi
	session_send p1 "CREATE TABLE remote.h6_t AS SELECT 7 AS x;
SELECT 'p1-created' AS result;" || return 1
	session_wait p1 p1-created 60 || return 1
	ok "engine $e of the persistent key mounts claim $claim"
	hash=$(key_hash_of "$e")
	key_watch_start "$hash" "$events" || return 1

	node=$(kctl -n "$NS" get pod "$frozen" -o jsonpath='{.spec.nodeName}') || return 1
	ip=$(kctl -n "$NS" get pod "$frozen" -o jsonpath='{.status.podIP}') || return 1
	if ! pid=$(node_pid "$frozen" "$node"); then
		bad "cannot find the gateway process of $frozen on the kind node $node"
		return 1
	fi
	restarts=$(restart_count "$frozen")
	say "  kill -STOP $pid on node $node (gateway $frozen) for ${HA_FREEZE_SECONDS}s"
	start=$(now)
	docker exec "$node" kill -STOP "$pid" || return 1
	FROZEN_NODE=$node FROZEN_PID=$pid
	# Waits in the frozen process until it resumes.
	start_persistent q1 late "$ip:9494" || return 1
	wait_for 90 "$takeover to take over the lease" leader_is "$takeover" || return 1
	wait_for 60 "service/$SVC to route to $takeover only" routes_only_to "$takeover" || return 1
	ok "$takeover leads $(($(now) - start))s after the freeze, and the Service routes to it"
	attach_persistent p2 default || return 1
	session_send p2 "SELECT 'p2-sees=' || CAST(x AS VARCHAR) AS result FROM remote.h6_t;" || return 1
	session_wait p2 p2-sees=7 60 '' || return 1
	expect_eq "$(persistent_engine default)" "$e" "the new leader gives a new session of the key the adopted engine $e" || return 1
	pf_start "$takeover" || return 1
	api GET "$ADMIN_URL" "/api/v1/volumes?owner=$HA_USER" "$out"
	expect_eq "$HTTP_STATUS $(json_value "$out" engine)" "200 $e" "the new leader lists claim $claim with engine $e" || return 1

	sleep_until $((start + HA_FREEZE_SECONDS))
	say "  kill -CONT $pid: $frozen resumes after $(($(now) - start))s"
	docker exec "$node" kill -CONT "$pid" || return 1
	FROZEN_NODE='' FROZEN_PID=''
	wait_for 60 "$frozen to step down and restart as a follower" restarted_follower "$frozen" "$restarts" || return 1
	kctl -n "$NS" logs "$frozen" --previous >"$log" 2>&1 || true
	expect_output "$log" "lost leadership" "the resumed gateway noticed that it lost the lease" || return 1
	expect_output "$log" "handing over: the successor serves" "the resumed gateway handed over to $takeover" || return 1
	wait_for 120 "the connect that waited in the frozen gateway to attach or fail" q1_done || return 1
	if grep -qF "q1-attached=ok" "$E2E_WORK/q1.log"; then
		say "  the connect to the frozen gateway attached through $takeover"
	else
		say "  the connect to the frozen gateway: $(grep -m1 Error "$E2E_WORK/q1.log")"
	fi
	if grep -F '"msg":"launching engine"' "$log" | grep -qF "/late/persistent"; then
		bad "the resumed gateway launched an engine of the key it had no lease for:"
		grep -F '"msg":"launching engine"' "$log" | indent
		return 1
	fi
	ok "the resumed gateway started no engine"
	late=$(persistent_engine late)
	if [ -n "$late" ]; then
		kctl -n "$NS" logs "$takeover" >"$takeover_log" 2>&1 || true
		if ! grep -F '"msg":"launching engine"' "$takeover_log" | grep -qF "\"engine\":\"$late\""; then
			bad "engine $late of the late key was not launched by the leader $takeover"
			return 1
		fi
		expect_eq "$(kctl -n "$NS" get pods -l "quackmux.io/key-hash=$(key_hash_of "$late")" -o name | grep -c .)" 1 \
			"the leader $takeover started engine $late of the late key for the relayed connect, the only pod of that key" || return 1
	else
		ok "no engine pod of the late key exists"
	fi

	wait_for 60 "two replicas with one leader" one_leader || return 1
	expect_eq "$LEADER" "$takeover" "$takeover still leads" || return 1
	pf_start "$FOLLOWER" || return 1
	api GET "$ADMIN_URL" /api/v1/volumes "$out"
	expect_eq "$HTTP_STATUS" 503 "GET /api/v1/volumes on the follower $FOLLOWER answers 503" || return 1
	api DELETE "$ADMIN_URL" "/api/v1/volumes/$claim" "$out"
	expect_eq "$HTTP_STATUS" 503 "DELETE /api/v1/volumes/$claim on the follower answers 503" || return 1
	pf_start "$LEADER" || return 1
	attempt=1
	while :; do
		session_send p1 "SELECT 'p1-after-$attempt=' || x AS result FROM remote.query('SELECT x FROM h6_t');" || return 1
		session_wait p1 "p1-after-$attempt=7" 60 '' && break
		[ "$attempt" -lt 3 ] || return 1
		warn "query $attempt of p1 after the failover failed, retrying"
		attempt=$((attempt + 1))
		sleep 3
	done
	ok "the session attached before the freeze still uses engine $e"
	if [ -n "$ENGINE_POD" ]; then
		# The clients of h2 stay attached through this failover as well.
		expect_both_attached h6-after || return 1
	fi
	expect_one_pod_at_a_time "$events" "$hash" || return 1

	for id in p1 p2 q1; do session_end "$id" 30 || true; done
	api DELETE "$ADMIN_URL" "/api/v1/engines/$e" "$out"
	expect_eq "$HTTP_STATUS" 202 "DELETE /api/v1/engines/$e" || return 1
	wait_for 90 "engine pod $e to be deleted" pod_gone "$e" || return 1
	api DELETE "$ADMIN_URL" "/api/v1/volumes/$claim" "$out"
	expect_eq "$HTTP_STATUS" 202 "DELETE /api/v1/volumes/$claim on the leader" || return 1
}

# Main -------------------------------------------------------------------------------

step "prerequisites"
kctl get namespace "$NS" >/dev/null 2>&1 || die "namespace $NS not found with context $KUBE_CONTEXT: run setup.sh first"
kctl -n "$NS" get deployment "$DEPLOY" >/dev/null 2>&1 || die "deployment/$DEPLOY not found in $NS: run setup.sh first"
make_overlay
OVERLAY_DIR=$HA_DIR OVERLAY_RENDERED=''
render_overlay
HA_OBJECTS=$(overlay_objects)
case $OVERLAY_RENDERED in
*"kind: PodDisruptionBudget"*) ;;
*) die "$HA_OVERLAY does not look like overlays/ha (no PodDisruptionBudget)" ;;
esac
# The HA configuration names the published engine image; the cluster runs the
# locally built one (setup.sh) under that name (imagePullPolicy IfNotPresent).
HA_ENGINE_IMAGE=$(printf '%s\n' "$OVERLAY_RENDERED" | awk '$1 == "image:" && $2 ~ /duckdb-engine/ { print $2; exit }')
if [ -n "$HA_ENGINE_IMAGE" ] && [ "$HA_ENGINE_IMAGE" != "$ENGINE_IMAGE" ]; then
	docker image inspect "$ENGINE_IMAGE" >/dev/null 2>&1 || die "engine image $ENGINE_IMAGE not found locally: run setup.sh first"
	docker tag "$ENGINE_IMAGE" "$HA_ENGINE_IMAGE"
	kind load docker-image --name "$KIND_CLUSTER" "$HA_ENGINE_IMAGE" >/dev/null || die "kind load docker-image $HA_ENGINE_IMAGE failed"
	ok "the cluster runs the local $ENGINE_IMAGE as $HA_ENGINE_IMAGE (the engine image of the HA configuration)"
fi
SVC=${QMX_SERVICE:-quackmux}
SVC_PORT=${QMX_SERVICE_PORT:-9494}
QUACK_URI=quack:$SVC:$SVC_PORT
ok "overlay $HA_DIR: $HA_OVERLAY with generated secrets and $GATEWAY_IMAGE, user $HA_USER"

step "switch from the running gateway to the HA overlay"
switch_to_ha || die "cannot switch to the HA overlay"
ok "scaled deployment/$DEPLOY to 0 and applied the HA overlay (deploy/kubernetes/README.md)"
ensure_client_pod || die "the client pod $CLIENT_POD did not start (image $ENGINE_IMAGE)"

run_scenario h1 "two ready replicas: the labelled leader is the only endpoint" scenario_election
run_scenario h2 "deleting the leader hands over within seconds; attachments survive" scenario_delete_leader
if [ -n "$ENGINE_POD" ]; then
	run_scenario h3 "a frozen leader loses the lease and steps down when it resumes" scenario_frozen_leader
	run_scenario h4 "a rollout completes on its own with one handover" scenario_rollout
	run_scenario h4b "a rollout of pods that could never lead stalls; the old pods keep serving" scenario_broken_rollout
	run_scenario h5 "the PodDisruptionBudget lets the leader go while the follower is ready" scenario_pdb
	run_scenario h7 "a query of about a minute survives the deletion of the leader" scenario_long_query
	run_scenario h8 "an ATTACH whose engine starts survives the deletion of the leader" scenario_attach_during_start
else
	bad "h3-h8 need the attachments of h2"
	SCENARIOS_FAILED="$SCENARIOS_FAILED h3 h4 h4b h5 h7 h8"
fi
if [ -n "$HA_PERSISTENT" ]; then
	run_scenario h6 "persistence: a frozen leader starts no second engine of a key" scenario_persistent_failover
else
	warn "h6 skipped: $HA_OVERLAY has no config.yaml with profiles that the persistent profile could be added to"
fi
close_clients

summary "kind HA e2e" || exit 1
