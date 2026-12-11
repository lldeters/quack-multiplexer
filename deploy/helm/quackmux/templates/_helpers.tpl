{{/*
Names. With the release name "quackmux" they are those of deploy/kubernetes:
Deployment and Service "quackmux", ServiceAccount, Role and RoleBinding
"quackmux-gateway", ConfigMap "quackmux-config-<hash>", and so on.
*/}}
{{- define "quackmux.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains "quackmux" .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-quackmux" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.labels: the labels of deploy/kubernetes (name, component, part-of)
plus those of Helm. Argument: dict "root" $ "component" COMPONENT.
*/}}
{{- define "quackmux.labels" -}}
app.kubernetes.io/name: quackmux
app.kubernetes.io/component: {{ .component }}
app.kubernetes.io/part-of: quackmux
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end -}}

{{/*
quackmux.selectorLabels: the labels of the gateway pods. The Deployment, the
Service, the NetworkPolicies, the PodDisruptionBudget and the anti-affinity
select them; they never change (a Deployment's selector is immutable).
*/}}
{{- define "quackmux.selectorLabels" -}}
app.kubernetes.io/name: quackmux
app.kubernetes.io/component: gateway
{{- end -}}

{{/* quackmux.serviceSelector: the Service selector; with ha.enabled the leader alone. */}}
{{- define "quackmux.serviceSelector" -}}
{{ include "quackmux.selectorLabels" . }}
{{- if .Values.ha.enabled }}
quackmux.io/leader: "true"
{{- end }}
{{- end -}}

{{- define "quackmux.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (printf "%s-gateway" (include "quackmux.fullname" .)) .Values.serviceAccount.name -}}
{{- else -}}
{{- required "serviceAccount.name is required with serviceAccount.create false" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "quackmux.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{/* quackmux.replicas: replicas, default 1 (2 with ha.enabled), checked. */}}
{{- define "quackmux.replicas" -}}
{{- $n := ternary 2 1 (eq .Values.ha.enabled true) -}}
{{- if not (kindIs "invalid" .Values.replicas) -}}
{{- $n = int .Values.replicas -}}
{{- end -}}
{{- if and (gt $n 1) (not .Values.ha.enabled) -}}
{{- fail (printf "replicas: %d gateways without leader election would all manage the engines; set ha.enabled true (or replicas 1)" $n) -}}
{{- end -}}
{{- if and .Values.ha.enabled (eq $n 1) -}}
{{- fail "replicas: ha.enabled with one replica has no standby, and its PodDisruptionBudget would block every eviction; use 2 or more" -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/* Secret names: an existing Secret or the chart's own. */}}
{{- define "quackmux.sessionKeySecret" -}}
{{- default (printf "%s-session-key" (include "quackmux.fullname" .)) .Values.secrets.sessionKey.existingSecret -}}
{{- end -}}

{{- define "quackmux.adminTokenSecret" -}}
{{- default (printf "%s-admin-token" (include "quackmux.fullname" .)) .Values.secrets.adminToken.existingSecret -}}
{{- end -}}

{{- define "quackmux.usersSecret" -}}
{{- default (printf "%s-users" (include "quackmux.fullname" .)) .Values.secrets.users.existingSecret -}}
{{- end -}}

{{/*
quackmux.checkExistingSecrets: an existing Secret must not be one that the
chart generates. The chart stops rendering it, so Helm takes it out of the
release: it deletes the users Secret and leaves the others unmanaged. Prints
nothing.
*/}}
{{- define "quackmux.checkExistingSecrets" -}}
{{- $fullname := include "quackmux.fullname" . -}}
{{- range $value, $suffix := dict "sessionKey" "session-key" "adminToken" "admin-token" "users" "users" -}}
{{- $own := printf "%s-%s" $fullname $suffix -}}
{{- if eq (dig $value "existingSecret" "" $.Values.secrets) $own -}}
{{- fail (printf "secrets.%s.existingSecret: %s is the Secret that the chart generates; copy its value into a Secret of your own and name that one (README.md, \"Secrets\")" $value $own) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.secretData prints the base64 value of the key "key" of the chart's
Secret "name": the value the Secret in the cluster already has, else a new
random one of 43 letters and digits (about 256 bits, like quackmux token).
Without a cluster (helm template, --dry-run=client) lookup finds nothing, and
every rendering generates new values. Argument: dict "root" $ "name" NAME
"key" KEY.
*/}}
{{- define "quackmux.secretData" -}}
{{- $old := lookup "v1" "Secret" .root.Release.Namespace .name -}}
{{- $value := "" -}}
{{- if $old -}}
{{- $value = index (default dict $old.data) .key | default "" -}}
{{- end -}}
{{- if $value -}}
{{- $value -}}
{{- else -}}
{{- randAlphaNum 43 | b64enc -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.usersFile: the users file built from the values "users". It fails
for a file the gateway would refuse (the rules of examples/users.yaml beyond
those of values.schema.json): the gateway keeps its previous users when a
changed file is invalid and does not start with one, so an upgrade would
report success while the change never applies.
*/}}
{{- define "quackmux.usersFile" -}}
{{- $users := default list .Values.users -}}
{{- $names := dict -}}
{{- $tokens := dict -}}
{{- range $i, $u := $users -}}
{{- $where := printf "users[%d]" $i -}}
{{- include "quackmux.checkName" (dict "where" (printf "%s.name" $where) "name" $u.name) -}}
{{- if hasKey $names $u.name -}}
{{- fail (printf "%s: user %q is defined twice (also %s)" $where $u.name (get $names $u.name)) -}}
{{- end -}}
{{- $_ := set $names $u.name $where -}}
{{- range $j, $g := default list $u.groups -}}
{{- include "quackmux.checkName" (dict "where" (printf "%s.groups[%d]" $where $j) "name" $g) -}}
{{- end -}}
{{- range $j, $t := default list $u.tokens -}}
{{- $twhere := printf "%s.tokens[%d]" $where $j -}}
{{- $hash := "" -}}
{{- if and $t.sha256 $t.plain -}}
{{- fail (printf "%s: set either sha256 or plain, not both" $twhere) -}}
{{- else if $t.sha256 -}}
{{- $hash = lower (trim $t.sha256) -}}
{{- else if $t.plain -}}
{{- $hash = sha256sum $t.plain -}}
{{- else -}}
{{- fail (printf "%s: needs sha256 (quackmux token, quackmux hash-token) or plain" $twhere) -}}
{{- end -}}
{{- if hasKey $tokens $hash -}}
{{- fail (printf "%s: duplicate token, already used by %s" $twhere (get $tokens $hash)) -}}
{{- end -}}
{{- $_ := set $tokens $hash $twhere -}}
{{- with trim (default "" $t.expires) -}}
{{- if (toDate "2006-01-02T15:04:05Z07:00" .).IsZero -}}
{{- fail (printf "%s: invalid expires %q (want RFC 3339 like 2027-01-01T00:00:00Z)" $twhere .) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toYaml (dict "users" $users) }}
{{- end -}}

{{/*
quackmux.checkName fails for a user or group name that the gateway refuses:
longer than 256 bytes, with leading or trailing white space, or with control
characters (empty ones values.schema.json refuses). Argument: dict "where"
WHERE "name" NAME.
*/}}
{{- define "quackmux.checkName" -}}
{{- if gt (len .name) 256 -}}
{{- fail (printf "%s: %q is longer than 256 bytes" .where .name) -}}
{{- else if ne (trim .name) .name -}}
{{- fail (printf "%s: %q has leading or trailing white space" .where .name) -}}
{{- else if regexMatch "\\p{Cc}" .name -}}
{{- fail (printf "%s: %q contains control characters" .where .name) -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.merge merges the map "src" into the map "dst" (in place): maps are
merged, null removes the key, every other value replaces the one in dst.
Prints nothing. Argument: dict "dst" DST "src" SRC.
*/}}
{{- define "quackmux.merge" -}}
{{- $dst := .dst -}}
{{- range $key, $value := .src -}}
{{- if kindIs "invalid" $value -}}
{{- $_ := unset $dst $key -}}
{{- else if and (kindIs "map" $value) (kindIs "map" (get $dst $key)) -}}
{{- $_ := include "quackmux.merge" (dict "dst" (get $dst $key) "src" $value) -}}
{{- else -}}
{{- $_ := set $dst $key (deepCopy $value) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.config prints the gateway configuration (config.yaml): configYaml,
else the shipped one (files/config.yaml, with ha.enabled files/config-ha.yaml:
copies of deploy/kubernetes/base/config.yaml and overlays/ha/config.yaml),
with the values "config" merged in. Unchanged it is the text as it is,
comments included; otherwise the merged configuration rendered anew.

The shipped configurations set server.drainTimeout. Values that set its
deprecated name config.server.shutdownTimeout but not config.server.drainTimeout
(as charts up to 0.2.x documented) remove it, so that the gateway applies
server.shutdownTimeout as its documentation says (when drainTimeout is unset).

It fails for a configuration that the chart cannot run: one whose ha.enabled
differs from the chart's, one that launches engines outside the release
namespace (the chart's Role, NetworkPolicies and the engines' data volumes
live in the release namespace), or one with a profile that extends a profile
the configuration does not define, e.g. after config.profiles.l: null while
large extends l (the gateway would refuse it at start-up).
*/}}
{{- define "quackmux.config" -}}
{{- $text := .Values.configYaml -}}
{{- $shipped := not $text -}}
{{- if $shipped -}}
{{- $text = .Files.Get (ternary "files/config-ha.yaml" "files/config.yaml" (eq .Values.ha.enabled true)) -}}
{{- end -}}
{{- $cfg := fromYaml $text -}}
{{- if hasKey $cfg "Error" -}}
{{- fail (printf "configYaml: not a YAML map: %s" (get $cfg "Error")) -}}
{{- end -}}
{{- $changed := false -}}
{{- /* The shipped configuration names the namespace quackmux; elsewhere the engines follow the release. */ -}}
{{- if and $shipped (ne .Release.Namespace "quackmux") -}}
{{- $k8s := dig "provider" "kubernetes" dict $cfg -}}
{{- if eq (toString (get $k8s "namespace")) "quackmux" -}}
{{- $_ := set $k8s "namespace" .Release.Namespace -}}
{{- $changed = true -}}
{{- end -}}
{{- end -}}
{{- $userServer := dig "server" nil (default dict .Values.config) -}}
{{- if and $shipped (kindIs "map" $userServer) (kindIs "map" (get $cfg "server")) -}}
{{- if and (hasKey $userServer "shutdownTimeout") (not (kindIs "invalid" (get $userServer "shutdownTimeout"))) (not (hasKey $userServer "drainTimeout")) -}}
{{- $_ := unset (get $cfg "server") "drainTimeout" -}}
{{- end -}}
{{- end -}}
{{- if .Values.config -}}
{{- $_ := include "quackmux.merge" (dict "dst" $cfg "src" .Values.config) -}}
{{- $changed = true -}}
{{- end -}}
{{- if ne (toString (dig "ha" "enabled" false $cfg)) (toString (eq .Values.ha.enabled true)) -}}
{{- fail (printf "the configuration sets ha.enabled %v, the chart value ha.enabled is %v: they must match (the chart value selects replicas, rollout strategy and Service selector)" (dig "ha" "enabled" false $cfg) (eq .Values.ha.enabled true)) -}}
{{- end -}}
{{- $profiles := get $cfg "profiles" -}}
{{- if kindIs "map" $profiles -}}
{{- range $name, $p := $profiles -}}
{{- if and (kindIs "map" $p) (hasKey $p "extends") (get $p "extends") -}}
{{- $parent := toString (get $p "extends") -}}
{{- if not (kindIs "map" (get $profiles $parent)) -}}
{{- fail (printf "profiles.%s extends %s, which the configuration does not define: remove %s too (config.profiles.%s: null) or let it extend another profile (deploy/kubernetes/README.md, \"Engine-Größen\")" $name $parent $name $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if eq (toString (dig "provider" "type" "kubernetes" $cfg)) "kubernetes" -}}
{{- $ns := toString (dig "provider" "kubernetes" "namespace" "" $cfg) -}}
{{- if and $ns (ne $ns .Release.Namespace) -}}
{{- fail (printf "the configuration launches engines in namespace %s (provider.kubernetes.namespace), the release is in %s: the chart supports engines in the release namespace only; set config.provider.kubernetes.namespace to %s or remove it" $ns .Release.Namespace .Release.Namespace) -}}
{{- end -}}
{{- end -}}
{{- if $changed -}}
{{- toYaml $cfg -}}
{{- else -}}
{{- $text -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.configMapName: <fullname>-config-<hash>, the hash the first 10 hex
digits of the SHA-256 of config.yaml (configmap.yaml).
*/}}
{{- define "quackmux.configMapName" -}}
{{- printf "%s-config-%s" (include "quackmux.fullname" .) (include "quackmux.config" . | sha256sum | trunc 10) -}}
{{- end -}}

{{/*
quackmux.affinity: the affinity of the values; with ha.enabled it has a
preferred podAntiAffinity (as overlays/ha) unless the values set
affinity.podAntiAffinity, so that a nodeAffinity alone keeps the replicas
spread over nodes.
*/}}
{{- define "quackmux.affinity" -}}
{{- $affinity := deepCopy (default dict .Values.affinity) -}}
{{- if and .Values.ha.enabled (not (hasKey $affinity "podAntiAffinity")) -}}
{{- $term := dict "topologyKey" "kubernetes.io/hostname" "labelSelector" (dict "matchLabels" (fromYaml (include "quackmux.selectorLabels" .))) -}}
{{- $_ := set $affinity "podAntiAffinity" (dict "preferredDuringSchedulingIgnoredDuringExecution" (list (dict "weight" 100 "podAffinityTerm" $term))) -}}
{{- end -}}
{{- with $affinity -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.nanoseconds prints a duration of the gateway configuration in
nanoseconds, as config.Duration reads it: a Go duration such as "30s" or
"1m30s", a number of seconds (also as a string), "" or "0" for none.
Argument: the value; null prints nothing.
*/}}
{{- define "quackmux.nanoseconds" -}}
{{- if kindIs "string" . -}}
{{- if or (eq . "") (eq . "0") -}}
0
{{- else if regexMatch "^[-+]?([0-9]+\\.?[0-9]*|\\.[0-9]+)([eE][-+]?[0-9]+)?$" . -}}
{{- int64 (mulf (float64 .) 1e9) -}}
{{- else -}}
{{- $t0 := toDate "2006-01-02" "2000-01-01" -}}
{{- sub (mustDateModify . $t0).UnixNano $t0.UnixNano -}}
{{- end -}}
{{- else if not (kindIs "invalid" .) -}}
{{- int64 (mulf (float64 .) 1e9) -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.shutdownNanoseconds prints how long the gateway may take from
SIGTERM until it ends, as the configuration bounds it (config.ShutdownBudget),
in nanoseconds: server.drainTimeout (when unset its deprecated name
server.shutdownTimeout, else 30s, with ha.enabled 9m), with ha.enabled plus
ha.handoverTimeout (default 20s, the release of the lease included), 2s for
the removal of the leader label (config.LabelRemovalTimeout) and
ha.deregistrationDelay (default 3s). Argument: the root context.
*/}}
{{- define "quackmux.shutdownNanoseconds" -}}
{{- $cfg := fromYaml (include "quackmux.config" .) -}}
{{- $ha := eq (toString (dig "ha" "enabled" false $cfg)) "true" -}}
{{- $drain := include "quackmux.nanoseconds" (dig "server" "drainTimeout" nil $cfg) -}}
{{- if not $drain -}}
{{- $drain = include "quackmux.nanoseconds" (dig "server" "shutdownTimeout" nil $cfg) -}}
{{- end -}}
{{- $sum := int64 (default (ternary "540000000000" "30000000000" $ha) $drain) -}}
{{- if $ha -}}
{{- $handover := include "quackmux.nanoseconds" (dig "ha" "handoverTimeout" nil $cfg) | default "20000000000" -}}
{{- $delay := include "quackmux.nanoseconds" (dig "ha" "deregistrationDelay" nil $cfg) | default "3000000000" -}}
{{- $sum = add $sum (int64 $handover) 2000000000 (int64 $delay) -}}
{{- end -}}
{{- $sum -}}
{{- end -}}

{{/*
quackmux.shutdownSeconds: quackmux.shutdownNanoseconds in whole seconds,
rounded down (the sum is exact, the rounding comes last). Argument: the root
context.
*/}}
{{- define "quackmux.shutdownSeconds" -}}
{{- div (include "quackmux.shutdownNanoseconds" . | int64) 1000000000 -}}
{{- end -}}

{{/*
quackmux.gracePeriodSum names the sum of quackmux.shutdownSeconds for
messages. Argument: the root context.
*/}}
{{- define "quackmux.gracePeriodSum" -}}
{{- if .Values.ha.enabled -}}
ha.handoverTimeout + 2s + ha.deregistrationDelay + server.drainTimeout
{{- else -}}
server.drainTimeout
{{- end -}}
{{- end -}}

{{/*
quackmux.terminationGracePeriodSeconds: the value terminationGracePeriodSeconds,
by default (null) computed from the configuration: quackmux.shutdownSeconds
plus 15s (45 for base, 580 with ha.enabled).
*/}}
{{- define "quackmux.terminationGracePeriodSeconds" -}}
{{- if kindIs "invalid" .Values.terminationGracePeriodSeconds -}}
{{- add (include "quackmux.shutdownSeconds" . | int64) 15 -}}
{{- else -}}
{{- int64 .Values.terminationGracePeriodSeconds -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.checkGracePeriod: the kubelet kills the gateway
terminationGracePeriodSeconds after SIGTERM. The gateway hands over (with
ha.enabled), then closes its Quack listener and drains; shortly before the
end of server.drainTimeout it answers the queries that still wait for their
engine. Killed earlier, a request it has read ends without an answer, and
the client may send the query again. An explicit value must therefore be
greater than quackmux.shutdownSeconds. Prints nothing.
*/}}
{{- define "quackmux.checkGracePeriod" -}}
{{- if not (kindIs "invalid" .Values.terminationGracePeriodSeconds) -}}
{{- $shutdown := include "quackmux.shutdownSeconds" . | int64 -}}
{{- if le (int64 .Values.terminationGracePeriodSeconds) $shutdown -}}
{{- fail (printf "terminationGracePeriodSeconds %v must be greater than %s of the configuration (%ds), with a margin (leave it null to get %d): the kubelet would kill the gateway before it has answered every request it read" .Values.terminationGracePeriodSeconds (include "quackmux.gracePeriodSum" .) $shutdown (add $shutdown 15)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.isGateway: "true" if the labels (a map) select gateway pods, those
of quackmux.selectorLabels. Argument: the labels.
*/}}
{{- define "quackmux.isGateway" -}}
{{- $labels := default dict . -}}
{{- if and (eq (toString (get $labels "app.kubernetes.io/name")) "quackmux") (eq (toString (get $labels "app.kubernetes.io/component")) "gateway") -}}
true
{{- end -}}
{{- end -}}

{{/*
quackmux.checkOneGateway: one gateway per namespace. The gateway pods of
every release carry the same labels (those of deploy/kubernetes; a
Deployment's selector is immutable), and the shipped configuration names the
same engine instance and lease: a second release, or an installation with
kubectl apply -k, in the same namespace would share the Service endpoints,
the PodDisruptionBudget, the lease and the engines. helm install and upgrade
check the Deployments in the namespace (lookup); helm template, helm rollback
and GitOps tools that render with helm template do not. Prints nothing.
*/}}
{{- define "quackmux.checkOneGateway" -}}
{{- range dig "items" list (lookup "apps/v1" "Deployment" .Release.Namespace "") -}}
{{- if include "quackmux.isGateway" (dig "spec" "selector" "matchLabels" dict .) -}}
{{- $release := dig "metadata" "annotations" "meta.helm.sh/release-name" "" . -}}
{{- $releaseNamespace := dig "metadata" "annotations" "meta.helm.sh/release-namespace" "" . -}}
{{- if not $release -}}
{{- fail (printf "namespace %s already has the gateway deployment/%s, not installed with Helm (kubectl apply -k?): one gateway per namespace, the two would share Services, PodDisruptionBudget, lease and engines; remove it first (README.md, \"Umstieg von Kustomize\") or use another namespace" $.Release.Namespace .metadata.name) -}}
{{- else if or (ne $release $.Release.Name) (ne $releaseNamespace $.Release.Namespace) -}}
{{- fail (printf "namespace %s already has the gateway deployment/%s of the Helm release %s: one gateway per namespace, the two would share Services, PodDisruptionBudget, lease and engines; use another namespace" $.Release.Namespace .metadata.name $release) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
quackmux.checkHASwitch: switching to ha.enabled must not start leaders next
to a gateway without leader election that still runs (both would manage the
engines). The README asks to scale it to 0 and to wait until its pod is gone;
helm install and upgrade check both against the cluster (lookup): with
ha.enabled they fail while the live Deployment has the Recreate strategy (no
leader election) and replicas, or while it, or no Deployment at all, leaves
gateway pods that have not ended. helm rollback renders nothing and is not
checked (README.md, "Hochverfügbarkeit"). Prints nothing.
*/}}
{{- define "quackmux.checkHASwitch" -}}
{{- if .Values.ha.enabled -}}
{{- $name := include "quackmux.fullname" . -}}
{{- $live := lookup "apps/v1" "Deployment" .Release.Namespace $name -}}
{{- $recreate := eq (toString (dig "spec" "strategy" "type" "" $live)) "Recreate" -}}
{{- if and $live $recreate (gt (int (dig "spec" "replicas" 0 $live)) 0) -}}
{{- fail (printf "ha.enabled: deployment/%s runs without leader election; scale it to 0 first (kubectl -n %s scale deployment/%s --replicas=0), wait until its pod is gone, then upgrade" $name .Release.Namespace $name) -}}
{{- end -}}
{{- if or (not $live) $recreate -}}
{{- $pods := list -}}
{{- range dig "items" list (lookup "v1" "Pod" .Release.Namespace "") -}}
{{- if and (include "quackmux.isGateway" (dig "metadata" "labels" dict .)) (not (has (dig "status" "phase" "" .) (list "Succeeded" "Failed"))) -}}
{{- $pods = append $pods .metadata.name -}}
{{- end -}}
{{- end -}}
{{- if $pods -}}
{{- fail (printf "ha.enabled: the gateway pods %s have not ended yet, and they may run without leader election; wait until they are gone (kubectl -n %s wait --for=delete pod -l app.kubernetes.io/name=quackmux,app.kubernetes.io/component=gateway --timeout=120s), then upgrade" (join ", " $pods) .Release.Namespace) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
