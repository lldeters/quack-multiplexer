// Package config defines the gateway configuration file (YAML) and its
// defaults and validation rules.
package config

import (
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"
)

// Config is the root of the configuration file.
type Config struct {
	Server   ServerConfig   `json:"server"`
	Admin    AdminConfig    `json:"admin"`
	Auth     AuthConfig     `json:"auth"`
	Defaults SessionOptions `json:"defaults"`
	// Overrides adjust defaults and permissions for matching users/groups.
	// The first matching entry wins.
	Overrides []Override     `json:"overrides,omitempty"`
	Session   SessionConfig  `json:"session"`
	Engine    EngineConfig   `json:"engine"`
	Limits    LimitsConfig   `json:"limits"`
	Provider  ProviderConfig `json:"provider"`
	// ProfileDefaults holds values that every profile inherits (image,
	// serviceAccountName, labels, ...). A profile's own values win: maps are
	// merged key by key, other values replace the inherited ones, and null
	// removes them (see resolveProfiles).
	ProfileDefaults Profile            `json:"profileDefaults,omitempty"`
	Profiles        map[string]Profile `json:"profiles"`
	Audit           AuditConfig        `json:"audit"`
	HA              HAConfig           `json:"ha"`
	Log             LogConfig          `json:"log"`
}

// ServerConfig configures the Quack-facing listener.
type ServerConfig struct {
	// Listen is the address of the Quack endpoint (default ":9494").
	Listen string     `json:"listen"`
	TLS    *TLSConfig `json:"tls,omitempty"`
	// SessionKeyFile holds the secret that seals connection ids. All replicas
	// must share it. The QUACKMUX_SESSION_KEY environment variable wins over
	// the file. Without either, a random key is generated and sessions do not
	// survive a gateway restart.
	SessionKeyFile string `json:"sessionKeyFile,omitempty"`
	// PreviousSessionKeyFiles hold earlier session keys: connection ids
	// sealed with them still open, new ones are sealed with the current key.
	// For rotating the key without ending sessions.
	PreviousSessionKeyFiles []string `json:"previousSessionKeyFiles,omitempty"`
	// Banner is returned on GET /.
	Banner string `json:"banner,omitempty"`
	// AllowedOrigins for CORS (DuckDB-Wasm clients). Default ["*"] like the
	// stock Quack server, but none with auth.mode none: without
	// authentication, any web page could run queries through the browser of
	// a user who reaches the gateway. Requests that carry an Origin header
	// (browsers send it with every POST) from other origins are refused. An
	// explicit empty list allows none.
	AllowedOrigins []string `json:"allowedOrigins,omitempty"`
	// MaxHandshakeBytes bounds a CONNECTION_REQUEST body (default 64KiB).
	MaxHandshakeBytes int `json:"maxHandshakeBytes,omitempty"`
	// ReadHeaderTimeout for incoming HTTP requests (default 30s).
	ReadHeaderTimeout Duration `json:"readHeaderTimeout,omitempty"`
	// IdleTimeout for keep-alive client connections (default 300s, the stock
	// quack_server_keep_alive_timeout).
	IdleTimeout Duration `json:"idleTimeout,omitempty"`
	// DrainTimeout is how long the requests in flight may still run after
	// the Quack listener closed at shutdown (default 30s; with ha.enabled
	// 9m, within the 10 min to which the cluster autoscaler caps the grace
	// period of an eviction). Shortly before it ends, the gateway answers
	// the queries that still wait for their engine with an error, so that
	// no client sends one again; what still runs at the end is cut off. 0s:
	// no drain. Without leader election every second of it is an outage of
	// a rollout (strategy Recreate).
	DrainTimeout Duration `json:"drainTimeout,omitempty"`
	// ShutdownTimeout is the deprecated name of DrainTimeout, used when
	// DrainTimeout is not set.
	ShutdownTimeout Duration `json:"shutdownTimeout,omitempty"`
	// Upstream configures the gateway's HTTP client towards engines.
	Upstream UpstreamConfig `json:"upstream"`

	// drainTimeoutFromAlias records that DrainTimeout was taken from
	// ShutdownTimeout (for the warning).
	drainTimeoutFromAlias bool
}

// TLSConfig enables HTTPS on a listener.
type TLSConfig struct {
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`
}

// UpstreamConfig tunes the connections from the gateway to engines.
type UpstreamConfig struct {
	DialTimeout Duration `json:"dialTimeout,omitempty"`
	// ResponseHeaderTimeout 0 disables the limit. FETCH requests block on the
	// engine until a batch is ready, so a limit must exceed the longest
	// expected wait for the first rows of a query.
	ResponseHeaderTimeout Duration `json:"responseHeaderTimeout,omitempty"`
	// MaxIdleConnsPerEngine bounds the idle keep-alive connections kept per
	// engine (default 256: a DuckDB client keeps up to 256 FETCH long-polls
	// open per session; below that, a burst opens and closes connections).
	MaxIdleConnsPerEngine int      `json:"maxIdleConnsPerEngine,omitempty"`
	IdleConnTimeout       Duration `json:"idleConnTimeout,omitempty"`
	// ControlTimeout bounds requests the gateway sends on its own
	// (DISCONNECT, CANCEL on behalf of a closed session).
	ControlTimeout Duration `json:"controlTimeout,omitempty"`
	// HandshakeTimeout bounds the handshake with an engine (the
	// CONNECTION_REQUEST of a client), which a healthy engine answers at
	// once. It is independent of the client: a client that gives up does
	// not leave a half-created backend connection behind.
	HandshakeTimeout Duration `json:"handshakeTimeout,omitempty"`
	// The engine's HTTP server (cpp-httplib) aborts a connection when the
	// peer stalls for 5s and rejects bodies over 100 MiB. Like nginx, the
	// gateway therefore buffers messages in memory so that slow clients never
	// stall an engine. Messages up to MaxBufferedRequestBytes /
	// MaxBufferedResponseBytes are buffered while the total stays within
	// BufferBudgetBytes; anything else is streamed. A negative value disables
	// buffering in that direction (always stream).
	MaxBufferedRequestBytes  int64 `json:"maxBufferedRequestBytes,omitempty"`
	MaxBufferedResponseBytes int64 `json:"maxBufferedResponseBytes,omitempty"`
	BufferBudgetBytes        int64 `json:"bufferBudgetBytes,omitempty"`
	// MaxBufferedBytesPerUser is the share of the budget one user's messages
	// may take at a time (default a quarter of BufferBudgetBytes): one user
	// cannot push everyone else onto streaming. A negative value disables
	// the share.
	MaxBufferedBytesPerUser int64 `json:"maxBufferedBytesPerUser,omitempty"`
	// MaxRequestBytes rejects larger messages up front (default 100 MiB, the
	// engine's own limit). 0 disables the check.
	MaxRequestBytes int64 `json:"maxRequestBytes,omitempty"`
}

// AdminConfig configures the admin/metrics listener.
type AdminConfig struct {
	// Listen address; empty disables the admin listener.
	Listen string `json:"listen"`
	// TokenFile holds the bearer token for /api. Without it the API is open
	// (only acceptable on a private network); /metrics, /healthz and /readyz
	// never need a token.
	TokenFile string     `json:"tokenFile,omitempty"`
	TLS       *TLSConfig `json:"tls,omitempty"`
}

// AuthConfig selects and configures the authenticator.
type AuthConfig struct {
	// Mode is one of "none", "static", "jwt".
	Mode   string           `json:"mode"`
	None   NoneAuthConfig   `json:"none"`
	Static StaticAuthConfig `json:"static"`
	JWT    JWTAuthConfig    `json:"jwt"`
}

// NoneAuthConfig is for development only: every token is accepted.
type NoneAuthConfig struct {
	// DefaultUser is used when the client names no user (default "anonymous").
	DefaultUser string `json:"defaultUser,omitempty"`
	// DefaultGroups are assigned to every identity.
	DefaultGroups []string `json:"defaultGroups,omitempty"`
}

// StaticAuthConfig reads users and token hashes from a YAML file.
type StaticAuthConfig struct {
	File string `json:"file"`
	// ReloadInterval re-reads the file when it changed (default 10s, 0 disables).
	ReloadInterval Duration `json:"reloadInterval,omitempty"`
}

// JWTAuthConfig validates JSON Web Tokens.
type JWTAuthConfig struct {
	Issuer   string   `json:"issuer,omitempty"`
	Audience []string `json:"audience,omitempty"`
	// UserClaim names the user (default "sub").
	UserClaim string `json:"userClaim,omitempty"`
	// GroupsClaim names a string or string-array claim (default "groups").
	GroupsClaim string `json:"groupsClaim,omitempty"`
	// Algorithms permitted (default ["RS256","ES256","HS256"] restricted to
	// the configured key types).
	Algorithms []string `json:"algorithms,omitempty"`
	// HMACSecretFile holds a shared secret for HS256/HS384/HS512.
	HMACSecretFile string `json:"hmacSecretFile,omitempty"`
	// PublicKeyFiles hold PEM encoded RSA/ECDSA/Ed25519 public keys.
	PublicKeyFiles []string `json:"publicKeyFiles,omitempty"`
	// JWKSURL is fetched and refreshed periodically.
	JWKSURL     string   `json:"jwksURL,omitempty"`
	JWKSRefresh Duration `json:"jwksRefresh,omitempty"`
	// Leeway tolerates clock skew for exp/nbf/iat (default 30s).
	Leeway Duration `json:"leeway,omitempty"`
	// CloseSessionsAtExpiry ends a session when the JWT it was opened with
	// expires (default false: the token is checked when the session opens,
	// and clients with short-lived tokens keep their attachment).
	CloseSessionsAtExpiry bool `json:"closeSessionsAtExpiry,omitempty"`
}

// SessionOptions are the per-session routing options a client may request.
type SessionOptions struct {
	ShareLevel string `json:"shareLevel,omitempty"`
	Subdomain  string `json:"subdomain,omitempty"`
	Profile    string `json:"profile,omitempty"`
	// Memory and CPU choose the engine size like the token options memory
	// and cpu, within the profile's sizing (profiles.<name>.sizing).
	Memory string `json:"memory,omitempty"`
	CPU    string `json:"cpu,omitempty"`
}

// Override adjusts defaults and permissions for some users or groups.
type Override struct {
	Users    []string       `json:"users,omitempty"`
	Groups   []string       `json:"groups,omitempty"`
	Defaults SessionOptions `json:"defaults,omitempty"`
	// AllowedShareLevels / AllowedProfiles restrict what matching users may
	// request (empty = no additional restriction).
	AllowedShareLevels []string `json:"allowedShareLevels,omitempty"`
	AllowedProfiles    []string `json:"allowedProfiles,omitempty"`
	// MaxSessions overrides limits.maxSessionsPerUser for matching users.
	MaxSessions int `json:"maxSessions,omitempty"`
	// QueryTimeout replaces the profile's and the global query time limit
	// (limits.queryTimeout) for matching users; nil keeps them, 0 disables
	// the limit.
	QueryTimeout *Duration `json:"queryTimeout,omitempty"`
}

// Matches reports whether the override applies to the identity.
func (o Override) Matches(user string, groups []string) bool {
	for _, u := range o.Users {
		if u == user || u == "*" {
			return true
		}
	}
	for _, g := range o.Groups {
		for _, have := range groups {
			if g == have {
				return true
			}
		}
	}
	return false
}

// SessionConfig controls session lifecycle.
type SessionConfig struct {
	// IdleTimeout closes sessions without queries (heartbeats do not count)
	// for this long. 0 disables. Default 6h (Kyuubi: kyuubi.session.idle.timeout).
	IdleTimeout Duration `json:"idleTimeout"`
	// MaxLifetime closes sessions older than this. 0 disables.
	MaxLifetime Duration `json:"maxLifetime"`
	// MinHeartbeatTimeout / MaxHeartbeatTimeout clamp the heartbeat lease the
	// client asks for (DuckDB default: 60s).
	MinHeartbeatTimeout Duration `json:"minHeartbeatTimeout"`
	MaxHeartbeatTimeout Duration `json:"maxHeartbeatTimeout"`
	// HeartbeatGrace is added to the lease before the gateway declares a
	// silent client dead and frees its engine connection.
	HeartbeatGrace Duration `json:"heartbeatGrace"`
	// BackendHeartbeatTimeout is the lease the gateway requests from the
	// engine. The gateway answers client heartbeats itself (a hung engine can
	// then never block a client's DETACH) and renews the engine lease every
	// third of this duration for quiet sessions. Default 1h.
	BackendHeartbeatTimeout Duration `json:"backendHeartbeatTimeout"`
	// TombstoneTTL keeps closed sessions around so clients get a precise
	// error message instead of "Invalid connection id".
	TombstoneTTL Duration `json:"tombstoneTTL"`
	// CheckInterval is the reaper period.
	CheckInterval Duration `json:"checkInterval"`
}

// EngineConfig controls engine lifecycle. Profiles may override timeouts.
type EngineConfig struct {
	// StartupTimeout bounds launching an engine until it is ready
	// (Kyuubi: kyuubi.session.engine.initialize.timeout).
	StartupTimeout Duration `json:"startupTimeout"`
	// IdleTimeout per share level: an engine without sessions for this long is
	// terminated (Kyuubi: kyuubi.session.engine.idle.timeout). CONNECTION
	// engines default to 0 = terminate as soon as their session ends.
	IdleTimeout map[string]Duration `json:"idleTimeout"`
	// MaxLifetime drains engines older than this (0 disables).
	MaxLifetime Duration `json:"maxLifetime"`
	// DrainTimeout force-closes sessions of a draining engine after this long.
	DrainTimeout Duration `json:"drainTimeout"`
	// RecoveryGrace keeps recovered engines alive after a gateway (re)start so
	// that their sessions can re-attach with their next heartbeat.
	RecoveryGrace Duration `json:"recoveryGrace"`
	// CloseOrphanedConnections closes the connections on recovered engines
	// whose engine lease ran out after a takeover without a session (see
	// CloseOrphanedConnectionsEnabled and OrphanGrace).
	CloseOrphanedConnections *bool `json:"closeOrphanedConnections,omitempty"`
	// CheckInterval is the reconcile period.
	CheckInterval Duration `json:"checkInterval"`
	// ReplaceOnSpecChange drains engines whose profile changed since launch.
	ReplaceOnSpecChange *bool `json:"replaceOnSpecChange,omitempty"`
	// FailedRetention keeps failed engines (pods) this long for debugging
	// before deleting them.
	FailedRetention Duration `json:"failedRetention"`
	// GatewayTimeout lets engine pods (provider kubernetes) stop themselves
	// once no gateway has renewed their deadline for this long: the gateway
	// is gone (uninstalled, scaled to zero, crash-looping). 0 disables it and
	// disarms running engines. Default max(2h, 2 *
	// session.backendHeartbeatTimeout); see EngineGatewayTimeout.
	GatewayTimeout Duration `json:"gatewayTimeout"`
}

// LimitsConfig protects the cluster. 0 means unlimited.
type LimitsConfig struct {
	MaxSessions        int `json:"maxSessions"`
	MaxSessionsPerUser int `json:"maxSessionsPerUser"`
	MaxEngines         int `json:"maxEngines"`
	MaxEnginesPerUser  int `json:"maxEnginesPerUser"`
	// MaxStartingEngines bounds concurrent launches.
	MaxStartingEngines int `json:"maxStartingEngines"`
	// QueryTimeout limits how long a client query may run, counted from
	// the moment the gateway forwards its PREPARE_REQUEST until the query
	// is over, fetches included; the gateway then cancels the query on the
	// engine (see internal/proxy/querylimit.go). 0 (the default) disables
	// it. Profiles and overrides can replace it.
	QueryTimeout Duration `json:"queryTimeout"`
}

// ProviderConfig selects where engines run.
type ProviderConfig struct {
	// Type is "kubernetes", "process" or "static".
	Type       string                   `json:"type"`
	Kubernetes KubernetesProviderConfig `json:"kubernetes"`
	Process    ProcessProviderConfig    `json:"process"`
	Static     StaticProviderConfig     `json:"static"`
}

// KubernetesProviderConfig configures engine pods.
type KubernetesProviderConfig struct {
	// Namespace for engine pods (default: the gateway's own namespace).
	Namespace string `json:"namespace,omitempty"`
	// Kubeconfig path; empty means in-cluster configuration.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	// Instance separates several gateways in one namespace (label value).
	Instance string `json:"instance,omitempty"`
	// NamePrefix for engine pods (default "quack").
	NamePrefix string `json:"namePrefix,omitempty"`
	// DeleteGracePeriod for engine pods (default 30s).
	DeleteGracePeriod Duration `json:"deleteGracePeriod,omitempty"`
	// QPS/Burst for the API client.
	QPS   float32 `json:"qps,omitempty"`
	Burst int     `json:"burst,omitempty"`
}

// ProcessProviderConfig runs engines as local processes (development).
type ProcessProviderConfig struct {
	// DuckDBPath is the DuckDB CLI binary (default "duckdb" from PATH).
	DuckDBPath string `json:"duckdbPath,omitempty"`
	// WorkDir holds per-engine scratch directories.
	WorkDir string `json:"workDir,omitempty"`
	// BindHost for engines (default 127.0.0.1).
	BindHost string `json:"bindHost,omitempty"`
	// PortRangeStart/End for engines (default 19500-19999).
	PortRangeStart int `json:"portRangeStart,omitempty"`
	PortRangeEnd   int `json:"portRangeEnd,omitempty"`
}

// StaticProviderConfig routes to engines that are managed elsewhere.
type StaticProviderConfig struct {
	Engines []StaticEngine `json:"engines"`
	// HealthInterval for GET / probes (default 10s).
	HealthInterval Duration `json:"healthInterval,omitempty"`
	// FailureThreshold is the number of probes in a row that must fail
	// before an engine is taken out of rotation (default 3). Its sessions
	// are closed then, so a single lost probe (a busy engine that sheds a
	// connection) must not count.
	FailureThreshold int `json:"failureThreshold,omitempty"`
}

// StaticEngine is a pre-existing Quack server.
type StaticEngine struct {
	Name string `json:"name"`
	// URL like http://duckdb.example:9494 (without /quack).
	URL       string `json:"url"`
	Token     string `json:"token,omitempty"`
	TokenFile string `json:"tokenFile,omitempty"`
	// The engine key this server answers for.
	ShareLevel string `json:"shareLevel"`
	Owner      string `json:"owner,omitempty"`
	Subdomain  string `json:"subdomain,omitempty"`
	Profile    string `json:"profile,omitempty"`
	PoolIndex  int    `json:"poolIndex,omitempty"`
}

// Profile describes one kind of engine.
type Profile struct {
	Description string `json:"description,omitempty"`
	// Extends names a profile whose values this one inherits, with the
	// merge rules of profileDefaults; chains are allowed, cycles are not.
	// The parent's values come after profileDefaults and before the
	// profile's own.
	Extends string `json:"extends,omitempty"`
	// Image is the engine container image (DuckDB 2.0 with quack). It
	// replaces the image of the podTemplate's engine container; without
	// both, DefaultEngineImage applies.
	Image string `json:"image,omitempty"`
	// ImagePullPolicy likewise replaces the podTemplate's (default
	// IfNotPresent).
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Database is the DuckDB database path inside the engine (":memory:";
	// with Persistence <mountPath>/engine.duckdb).
	Database string `json:"database,omitempty"`
	// InitSQL runs before the Quack server starts (ATTACH, SET, secrets...).
	InitSQL string `json:"initSQL,omitempty"`
	// PostStartSQL runs right after the Quack server has started, on the
	// same connection: settings that would break the start, such as
	// SET enable_external_access = false and SET lock_configuration = true.
	// Clients may already connect while it runs.
	PostStartSQL string `json:"postStartSQL,omitempty"`
	// Settings are applied with SET before the server starts.
	Settings map[string]string `json:"settings,omitempty"`
	// Sizing lets clients choose memory and CPU of their engine per session
	// (token options memory and cpu) within bounds; nil: they cannot.
	Sizing *SizingConfig `json:"sizing,omitempty"`
	// Pool spreads sessions of one key over several engines.
	Pool PoolConfig `json:"pool,omitempty"`
	// WarmPool keeps idle engines ready for CONNECTION share level.
	WarmPool WarmPoolConfig `json:"warmPool,omitempty"`
	// Access control. Empty means unrestricted.
	AllowedShareLevels []string `json:"allowedShareLevels,omitempty"`
	AllowedUsers       []string `json:"allowedUsers,omitempty"`
	AllowedGroups      []string `json:"allowedGroups,omitempty"`
	// AllowedSubdomains restricts the subdomains of USER, GROUP and SERVER
	// sessions. Required with Persistence: every subdomain of an owner gets
	// a volume of its own, and an open list would let users create volumes
	// without bound.
	AllowedSubdomains []string `json:"allowedSubdomains,omitempty"`
	// Persistence gives every engine key of the profile its own
	// PersistentVolumeClaim (Kubernetes provider only).
	Persistence *PersistenceConfig `json:"persistence,omitempty"`
	// MaxEngines bounds the engines of this profile, warm ones included,
	// and MaxEnginesPerUser the engines of this profile that one user
	// started or claimed (0 = no bound beyond limits.*). limits.maxEngines
	// and limits.maxEnginesPerUser count engines whatever their size; these
	// keep a few users from reserving the cluster with large engines. A
	// profile that inherits a limit through extends shares it with the
	// profile that sets it (Config.ProfileLimitScope).
	MaxEngines        int `json:"maxEngines,omitempty"`
	MaxEnginesPerUser int `json:"maxEnginesPerUser,omitempty"`
	// maxEnginesScope and maxEnginesPerUserScope name the profile that sets
	// MaxEngines and MaxEnginesPerUser: this one or one it extends. Empty
	// means this one.
	maxEnginesScope, maxEnginesPerUserScope string
	// Lifecycle overrides (nil = engine.* defaults). IdleTimeout covers
	// USER, GROUP and SERVER engines; CONNECTION engines keep
	// engine.idleTimeout.CONNECTION (see EngineIdleTimeout).
	StartupTimeout *Duration `json:"startupTimeout,omitempty"`
	IdleTimeout    *Duration `json:"idleTimeout,omitempty"`
	MaxLifetime    *Duration `json:"maxLifetime,omitempty"`
	// GatewayTimeout replaces engine.gatewayTimeout for the engines of this
	// profile (nil keeps it, 0 disables the deadline for them).
	GatewayTimeout *Duration `json:"gatewayTimeout,omitempty"`
	// QueryTimeout replaces limits.queryTimeout for sessions on this profile
	// (nil keeps it, 0 disables the limit).
	QueryTimeout *Duration `json:"queryTimeout,omitempty"`
	// ResetOnIdle detaches the databases that sessions attached to a USER,
	// GROUP or SERVER engine of the profile once its last session ended,
	// against the list of databases the engine had when it became ready
	// (package engine, reset.go). A gateway policy that does not shape the
	// pod: changing it does not replace running engines.
	ResetOnIdle bool `json:"resetOnIdle,omitempty"`
	// CatalogViews lets Quack clients attach the engine although it lists
	// tables they cannot bind (Iceberg tables not loaded yet, with a column
	// of type UNKNOWN): the engine's authorization function lists them as
	// views, which the client resolves on the engine when they are used.
	// The init SQL creates the macros (package engine, catalogviews.sql) and
	// selects the authorization function after the profile's own init SQL;
	// it combines with the hardening of images/engine/authorize.sql.
	CatalogViews bool `json:"catalogViews,omitempty"`
	// Kubernetes pod shaping.
	Resources          corev1.ResourceRequirements   `json:"resources,omitempty"`
	Env                []corev1.EnvVar               `json:"env,omitempty"`
	NodeSelector       map[string]string             `json:"nodeSelector,omitempty"`
	Tolerations        []corev1.Toleration           `json:"tolerations,omitempty"`
	Affinity           *corev1.Affinity              `json:"affinity,omitempty"`
	ServiceAccountName string                        `json:"serviceAccountName,omitempty"`
	ImagePullSecrets   []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	PriorityClassName  string                        `json:"priorityClassName,omitempty"`
	Labels             map[string]string             `json:"labels,omitempty"`
	Annotations        map[string]string             `json:"annotations,omitempty"`
	// PodTemplate is an optional base pod; the gateway adds everything it
	// needs (labels, token, probes, the engine container) on top of it.
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
}

// PoolConfig mirrors kyuubi.engine.pool.size / selectPolicy.
type PoolConfig struct {
	Size int `json:"size,omitempty"`
	// SelectPolicy is RANDOM or POLLING (round robin).
	SelectPolicy string `json:"selectPolicy,omitempty"`
}

// WarmPoolConfig keeps pre-started engines for CONNECTION share level.
type WarmPoolConfig struct {
	Size int `json:"size,omitempty"`
}

// PersistenceConfig gives every engine key of a profile (every user, group
// or subdomain) a PersistentVolumeClaim of its own, mounted at MountPath.
// The gateway creates the claim before the first engine of the key and keeps
// it when engines end. There is never more than one engine per key: a
// successor starts only after its predecessor's pod is gone.
type PersistenceConfig struct {
	// Size is the storage request of new claims, e.g. 10Gi (required).
	Size resource.Quantity `json:"size"`
	// StorageClassName of new claims; empty means the cluster's default.
	StorageClassName string `json:"storageClassName,omitempty"`
	// AccessMode of new claims: ReadWriteOncePod (default) or ReadWriteOnce.
	AccessMode corev1.PersistentVolumeAccessMode `json:"accessMode,omitempty"`
	// MountPath of the volume in the engine container (default /data).
	MountPath string `json:"mountPath,omitempty"`
	// Labels and Annotations are added to new claims (e.g. for backups).
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// Persistence defaults.
const (
	DefaultPersistenceMountPath = "/data"
	// DefaultPersistentDatabase is the database file in the mount path.
	DefaultPersistentDatabase = "engine.duckdb"
)

// subdomainRE restricts subdomains to label-safe names, like Kyuubi's
// [a-zA-Z_0-9-]{1,14} rule but a little more permissive in length.
var subdomainRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`)

// ValidSubdomain reports whether s is an acceptable subdomain.
func ValidSubdomain(s string) bool { return subdomainRE.MatchString(s) }

// AuditConfig controls the query audit log.
type AuditConfig struct {
	// Enabled logs every PREPARE_REQUEST (user, session, engine, SQL).
	Enabled bool `json:"enabled"`
	// MaxQueryBytes truncates logged SQL (default 4096).
	MaxQueryBytes int `json:"maxQueryBytes,omitempty"`
}

// HAConfig enables leader election (only the leader serves traffic).
type HAConfig struct {
	Enabled       bool     `json:"enabled"`
	LeaseName     string   `json:"leaseName,omitempty"`
	Namespace     string   `json:"namespace,omitempty"`
	LeaseDuration Duration `json:"leaseDuration,omitempty"`
	RenewDeadline Duration `json:"renewDeadline,omitempty"`
	RetryPeriod   Duration `json:"retryPeriod,omitempty"`
	// DeregistrationDelay is how long a leader that shuts down keeps its
	// Quack listener open after it removed its leader label: until
	// kube-proxy has caught up, it still sends new connections to the pod,
	// whose requests are then relayed to the successor (without one,
	// answered with an error) instead of hanging in connect once the pod is
	// gone (default 3s; 0s turns it off). The drain (server.drainTimeout)
	// starts after it.
	DeregistrationDelay Duration `json:"deregistrationDelay,omitempty"`
	// HandoverTimeout bounds the handover of a leader that shuts down: the
	// release of the lease and the wait for a successor that serves take at
	// most this long together (default 20s). It must stay below 30s, the
	// http_timeout after which clients that pin ssl_fingerprint give up on a
	// request, and should be at least 2.2 x retryPeriod + 3s, the time a
	// follower may need to take a released lease over and serve (Warnings).
	// The grace period of the pod covers it: ha.handoverTimeout + 2s (the
	// removal of the leader label) + ha.deregistrationDelay +
	// server.drainTimeout plus a margin (ShutdownBudget).
	HandoverTimeout Duration `json:"handoverTimeout,omitempty"`
}

// Defaults of server.drainTimeout without and with leader election, and of
// ha.handoverTimeout and ha.deregistrationDelay.
const (
	DefaultDrainTimeout        = 30 * time.Second
	DefaultHADrainTimeout      = 9 * time.Minute
	DefaultHandoverTimeout     = 20 * time.Second
	DefaultDeregistrationDelay = 3 * time.Second
)

// MaxHandoverTimeout is the bound of ha.handoverTimeout (exclusive): the
// default http_timeout of DuckDB clients that pin ssl_fingerprint
// (docs/research-notes.md), after which they give up on a request.
const MaxHandoverTimeout = 30 * time.Second

// LogConfig controls logging.
type LogConfig struct {
	// Level is debug, info, warn or error.
	Level string `json:"level,omitempty"`
	// Format is "json" or "text".
	Format string `json:"format,omitempty"`
}

// Load reads, defaults and validates a configuration file.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

// Parse decodes YAML, applies defaults and validates.
func Parse(raw []byte) (*Config, error) {
	var c Config
	// The first pass checks the file as written: unknown fields, duplicate
	// keys and types, also those of profileDefaults and of profiles that
	// are only inherited from.
	if err := yaml.UnmarshalStrict(raw, &c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	extends := make(map[string]string, len(c.Profiles))
	for name, p := range c.Profiles {
		extends[name] = p.Extends
	}
	res, err := resolveProfiles(raw, extends)
	if err != nil {
		return nil, err
	}
	if res.json != nil {
		c = Config{}
		if err := yaml.UnmarshalStrict(res.json, &c); err != nil {
			return nil, fmt.Errorf("parse config: %w", err)
		}
		for name, sc := range res.scopes {
			if p, ok := c.Profiles[name]; ok {
				p.maxEnginesScope, p.maxEnginesPerUserScope = sc.maxEngines, sc.maxEnginesPerUser
				c.Profiles[name] = p
			}
		}
	}
	c.ApplyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// setDur applies a default unless the duration was configured explicitly
// (an explicit 0 means "disabled" where the field documents it).
func setDur(d *Duration, def time.Duration) {
	if !d.IsSet() {
		*d = D(def)
	}
}

func setStr(s *string, def string) {
	if *s == "" {
		*s = def
	}
}

func setInt(i *int, def int) {
	if *i == 0 {
		*i = def
	}
}

// DefaultProfileName is used when no profile is configured or requested.
const DefaultProfileName = "default"

// DefaultEngineImage is the published image built from images/engine: DuckDB
// 2.0.0 for this release (scripts/set-version.sh, docs/releasing.md).
const DefaultEngineImage = "ghcr.io/lldeters/duckdb-engine:2.0.0-0.3.1"

// ApplyDefaults fills unset fields. Zero durations that mean "disabled" are
// only defaulted where documented.
func (c *Config) ApplyDefaults() {
	s := &c.Server
	setStr(&s.Listen, ":9494")
	setInt(&s.MaxHandshakeBytes, 64<<10)
	setDur(&s.ReadHeaderTimeout, 30*time.Second)
	setDur(&s.IdleTimeout, 300*time.Second)
	if !s.DrainTimeout.IsSet() && s.ShutdownTimeout.IsSet() {
		// The deprecated name.
		s.DrainTimeout, s.drainTimeoutFromAlias = s.ShutdownTimeout, true
	}
	if c.HA.Enabled {
		// A successor serves meanwhile, so the drain delays nobody; with the
		// handover it stays within the cap of the cluster autoscaler
		// (shutdownWarnings).
		setDur(&s.DrainTimeout, DefaultHADrainTimeout)
	} else {
		// Without leader election every second of the drain is an outage of
		// a rollout (Recreate).
		setDur(&s.DrainTimeout, DefaultDrainTimeout)
	}
	setStr(&s.Banner, "This is a quackmux gateway for DuckDB Quack. Use ATTACH 'quack:...' to connect here.\n")
	if s.AllowedOrigins == nil {
		if c.Auth.Mode == "none" {
			s.AllowedOrigins = []string{}
		} else {
			s.AllowedOrigins = []string{"*"}
		}
	}
	u := &s.Upstream
	setDur(&u.DialTimeout, 5*time.Second)
	setInt(&u.MaxIdleConnsPerEngine, 256)
	setDur(&u.IdleConnTimeout, 90*time.Second)
	setDur(&u.ControlTimeout, 10*time.Second)
	setDur(&u.HandshakeTimeout, 30*time.Second)
	if u.MaxBufferedRequestBytes == 0 {
		u.MaxBufferedRequestBytes = 100 << 20
	}
	if u.MaxBufferedResponseBytes == 0 {
		u.MaxBufferedResponseBytes = 64 << 20
	}
	if u.BufferBudgetBytes == 0 {
		u.BufferBudgetBytes = 1 << 30
	}
	if u.MaxBufferedBytesPerUser == 0 {
		u.MaxBufferedBytesPerUser = max(u.BufferBudgetBytes/4, 0)
	}
	if u.MaxRequestBytes == 0 {
		u.MaxRequestBytes = 100 << 20
	}

	if c.Admin.TokenFile == "" {
		// Without a token the admin API (which can close sessions and stop
		// engines) is only reachable from this machine unless configured
		// otherwise.
		setStr(&c.Admin.Listen, "127.0.0.1:9495")
	} else {
		setStr(&c.Admin.Listen, ":9495")
	}

	setStr(&c.Auth.Mode, "static")
	setStr(&c.Auth.None.DefaultUser, "anonymous")
	setDur(&c.Auth.Static.ReloadInterval, 10*time.Second)
	j := &c.Auth.JWT
	setStr(&j.UserClaim, "sub")
	setStr(&j.GroupsClaim, "groups")
	setDur(&j.Leeway, 30*time.Second)
	setDur(&j.JWKSRefresh, 15*time.Minute)

	d := &c.Defaults
	setStr(&d.ShareLevel, "USER")
	setStr(&d.Subdomain, "default")
	setStr(&d.Profile, DefaultProfileName)

	ss := &c.Session
	setDur(&ss.IdleTimeout, 6*time.Hour)
	setDur(&ss.MaxLifetime, 0)
	setDur(&ss.MinHeartbeatTimeout, 5*time.Second)
	setDur(&ss.MaxHeartbeatTimeout, 300*time.Second)
	setDur(&ss.HeartbeatGrace, 15*time.Second)
	setDur(&ss.BackendHeartbeatTimeout, time.Hour)
	setDur(&ss.TombstoneTTL, time.Hour)
	setDur(&ss.CheckInterval, 5*time.Second)

	e := &c.Engine
	setDur(&e.StartupTimeout, 180*time.Second)
	if e.IdleTimeout == nil {
		e.IdleTimeout = map[string]Duration{}
	}
	norm := map[string]Duration{}
	for k, v := range e.IdleTimeout {
		norm[strings.ToUpper(k)] = v
	}
	e.IdleTimeout = norm
	for lvl, def := range map[string]time.Duration{"USER": 30 * time.Minute, "GROUP": 30 * time.Minute, "SERVER": 30 * time.Minute} {
		if _, ok := e.IdleTimeout[lvl]; !ok {
			e.IdleTimeout[lvl] = D(def)
		}
	}
	if _, ok := e.IdleTimeout["CONNECTION"]; !ok {
		e.IdleTimeout["CONNECTION"] = D(0)
	}
	setDur(&e.MaxLifetime, 0)
	setDur(&e.DrainTimeout, time.Hour)
	// Long enough for every client to send at least one heartbeat (DuckDB
	// heartbeats every lease/3 with +-20% jitter).
	setDur(&e.RecoveryGrace, ss.MaxHeartbeatTimeout.Duration/2+30*time.Second)
	setDur(&e.CheckInterval, 5*time.Second)
	if e.ReplaceOnSpecChange == nil {
		t := true
		e.ReplaceOnSpecChange = &t
	}
	setDur(&e.FailedRetention, 10*time.Minute)
	// Sessions survive a gateway outage only as long as their engine lease
	// (session.backendHeartbeatTimeout); an engine that stops itself later
	// loses nothing a returning gateway could still adopt.
	setDur(&e.GatewayTimeout, max(DefaultGatewayTimeout, 2*ss.BackendHeartbeatTimeout.Duration))

	l := &c.Limits
	setInt(&l.MaxStartingEngines, 20)

	p := &c.Provider
	setStr(&p.Type, "kubernetes")
	k := &p.Kubernetes
	setStr(&k.Instance, "default")
	setStr(&k.NamePrefix, "quack")
	setDur(&k.DeleteGracePeriod, 30*time.Second)
	if k.QPS == 0 {
		k.QPS = 20
	}
	setInt(&k.Burst, 40)
	pr := &p.Process
	setStr(&pr.DuckDBPath, "duckdb")
	setStr(&pr.BindHost, "127.0.0.1")
	setInt(&pr.PortRangeStart, 19500)
	setInt(&pr.PortRangeEnd, 19999)
	setDur(&p.Static.HealthInterval, 10*time.Second)
	setInt(&p.Static.FailureThreshold, 3)

	if len(c.Profiles) == 0 {
		c.Profiles = map[string]Profile{DefaultProfileName: {}}
	}
	for name, prof := range c.Profiles {
		// Image and ImagePullPolicy stay empty: the Kubernetes provider
		// takes them from the profile's podTemplate, else the defaults.
		if ps := prof.Persistence; ps != nil {
			setStr(&ps.MountPath, DefaultPersistenceMountPath)
			if ps.AccessMode == "" {
				ps.AccessMode = corev1.ReadWriteOncePod
			}
			setStr(&prof.Database, path.Join(ps.MountPath, DefaultPersistentDatabase))
		}
		setStr(&prof.Database, ":memory:")
		setInt(&prof.Pool.Size, 1)
		setStr(&prof.Pool.SelectPolicy, "RANDOM")
		prof.Pool.SelectPolicy = strings.ToUpper(prof.Pool.SelectPolicy)
		c.Profiles[name] = prof
	}

	setInt(&c.Audit.MaxQueryBytes, 4096)

	h := &c.HA
	setStr(&h.LeaseName, "quackmux-"+k.Instance)
	setDur(&h.LeaseDuration, 15*time.Second)
	setDur(&h.RenewDeadline, 10*time.Second)
	setDur(&h.RetryPeriod, 2*time.Second)
	// The drain (server.drainTimeout) starts only after the handover and
	// the delay, so neither takes time from it.
	setDur(&h.DeregistrationDelay, DefaultDeregistrationDelay)
	setDur(&h.HandoverTimeout, DefaultHandoverTimeout)

	setStr(&c.Log.Level, "info")
	setStr(&c.Log.Format, "json")
}

var validShareLevels = map[string]bool{"CONNECTION": true, "USER": true, "GROUP": true, "SERVER": true}

// Validate checks the configuration for consistency.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	switch c.Auth.Mode {
	case "none":
	case "static":
		if c.Auth.Static.File == "" {
			add("auth.static.file is required for auth.mode=static")
		}
	case "jwt":
		j := c.Auth.JWT
		if j.HMACSecretFile == "" && len(j.PublicKeyFiles) == 0 && j.JWKSURL == "" {
			add("auth.jwt needs hmacSecretFile, publicKeyFiles or jwksURL")
		}
	default:
		add("auth.mode must be none, static or jwt, got %q", c.Auth.Mode)
	}

	checkLevel := func(field, v string) {
		if !validShareLevels[strings.ToUpper(v)] {
			add("%s: unknown share level %q", field, v)
		}
	}
	checkLevel("defaults.shareLevel", c.Defaults.ShareLevel)
	if _, ok := c.Profiles[c.Defaults.Profile]; !ok {
		add("defaults.profile %q is not defined in profiles", c.Defaults.Profile)
	}
	checkSizeDefaults := func(field string, d SessionOptions) {
		if d.Memory != "" {
			if _, err := ParseMemoryOption(d.Memory); err != nil {
				add("%s.memory: %v", field, err)
			}
		}
		if d.CPU != "" {
			if _, err := ParseCPUOption(d.CPU); err != nil {
				add("%s.cpu: %v", field, err)
			}
		}
	}
	checkSizeDefaults("defaults", c.Defaults)
	for i, o := range c.Overrides {
		if len(o.Users) == 0 && len(o.Groups) == 0 {
			add("overrides[%d] matches nobody (set users or groups)", i)
		}
		if o.Defaults.ShareLevel != "" {
			checkLevel(fmt.Sprintf("overrides[%d].defaults.shareLevel", i), o.Defaults.ShareLevel)
		}
		if o.Defaults.Profile != "" {
			if _, ok := c.Profiles[o.Defaults.Profile]; !ok {
				add("overrides[%d].defaults.profile %q is not defined", i, o.Defaults.Profile)
			}
		}
		checkSizeDefaults(fmt.Sprintf("overrides[%d].defaults", i), o.Defaults)
		for _, l := range o.AllowedShareLevels {
			checkLevel(fmt.Sprintf("overrides[%d].allowedShareLevels", i), l)
		}
		for _, p := range o.AllowedProfiles {
			if _, ok := c.Profiles[p]; !ok {
				add("overrides[%d].allowedProfiles: %q is not defined", i, p)
			}
		}
	}
	if c.ProfileDefaults.MaxEngines != 0 || c.ProfileDefaults.MaxEnginesPerUser != 0 {
		add("profileDefaults.maxEngines and maxEnginesPerUser are not allowed: limits.maxEngines and " +
			"limits.maxEnginesPerUser bound all profiles together; set the limits of a size in its profile")
	}
	if c.ProfileDefaults.Extends != "" {
		add("profileDefaults.extends is not allowed: profileDefaults applies to every profile")
	}
	for lvl := range c.Engine.IdleTimeout {
		checkLevel("engine.idleTimeout", lvl)
	}
	defaultsErrs, _ := c.checkDefaults()
	errs = append(errs, defaultsErrs...)

	ss := c.Session
	if ss.MinHeartbeatTimeout.Duration < time.Second {
		add("session.minHeartbeatTimeout must be at least 1s")
	}
	if ss.MaxHeartbeatTimeout.Duration < ss.MinHeartbeatTimeout.Duration {
		add("session.maxHeartbeatTimeout must be >= session.minHeartbeatTimeout")
	}
	if ss.MaxHeartbeatTimeout.Duration > 65535*time.Second {
		add("session.maxHeartbeatTimeout must not exceed 65535s")
	}
	if ss.BackendHeartbeatTimeout.Duration < 30*time.Second {
		add("session.backendHeartbeatTimeout must be at least 30s")
	}
	if ss.CheckInterval.Duration <= 0 || c.Engine.CheckInterval.Duration <= 0 {
		add("session.checkInterval and engine.checkInterval must be positive")
	}
	if c.Engine.RecoveryGrace.Duration < ss.MaxHeartbeatTimeout.Duration*2/5 {
		add("engine.recoveryGrace (%s) must cover at least one heartbeat interval (>= 0.4 * session.maxHeartbeatTimeout)", c.Engine.RecoveryGrace.Duration)
	}
	if d := c.Engine.GatewayTimeout.Duration; d < 0 || (d > 0 && d < MinGatewayTimeout) {
		add("engine.gatewayTimeout (%s) must be 0 (off) or at least %s", d, MinGatewayTimeout)
	}

	switch c.Provider.Type {
	case "kubernetes":
	case "process":
		pr := c.Provider.Process
		if pr.PortRangeStart <= 0 || pr.PortRangeEnd > 65535 || pr.PortRangeStart > pr.PortRangeEnd {
			add("provider.process port range %d-%d is invalid", pr.PortRangeStart, pr.PortRangeEnd)
		}
	case "static":
		if len(c.Provider.Static.Engines) == 0 {
			add("provider.static.engines must not be empty")
		}
		seen := map[string]bool{}
		for i, e := range c.Provider.Static.Engines {
			if e.Name == "" || e.URL == "" {
				add("provider.static.engines[%d] needs name and url", i)
			}
			if seen[e.Name] {
				add("provider.static.engines[%d]: duplicate name %q", i, e.Name)
			}
			seen[e.Name] = true
			if e.Token == "" && e.TokenFile == "" {
				add("provider.static.engines[%d] needs token or tokenFile", i)
			}
			checkLevel(fmt.Sprintf("provider.static.engines[%d].shareLevel", i), e.ShareLevel)
			if strings.EqualFold(e.ShareLevel, "CONNECTION") {
				add("provider.static.engines[%d]: CONNECTION share level needs a provider that can launch engines", i)
			}
		}
	default:
		add("provider.type must be kubernetes, process or static, got %q", c.Provider.Type)
	}

	names := make([]string, 0, len(c.Profiles))
	for name := range c.Profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		p := c.Profiles[name]
		if name == "" || strings.ContainsAny(name, "/#?&= ") {
			add("profile name %q is invalid", name)
		}
		if p.Pool.Size < 1 || p.Pool.Size > 64 {
			add("profiles.%s.pool.size must be between 1 and 64", name)
		}
		if p.Pool.SelectPolicy != "RANDOM" && p.Pool.SelectPolicy != "POLLING" {
			add("profiles.%s.pool.selectPolicy must be RANDOM or POLLING", name)
		}
		if p.WarmPool.Size < 0 || p.WarmPool.Size > 64 {
			add("profiles.%s.warmPool.size must be between 0 and 64", name)
		}
		if p.MaxEngines < 0 || p.MaxEnginesPerUser < 0 {
			add("profiles.%s.maxEngines and maxEnginesPerUser must not be negative", name)
		}
		if g := p.GatewayTimeout; g != nil && (g.Duration < 0 || (g.Duration > 0 && g.Duration < MinGatewayTimeout)) {
			add("profiles.%s.gatewayTimeout (%s) must be 0 (off) or at least %s", name, g.Duration, MinGatewayTimeout)
		}
		for _, l := range p.AllowedShareLevels {
			checkLevel(fmt.Sprintf("profiles.%s.allowedShareLevels", name), l)
		}
		for _, s := range p.AllowedSubdomains {
			if !ValidSubdomain(s) {
				add("profiles.%s.allowedSubdomains: %q is not a valid subdomain (lower-case letters, digits and '-', at most 32 characters)", name, s)
			}
		}
		if p.Persistence != nil {
			errs = append(errs, validatePersistence(name, p, c.Provider.Type)...)
		}
		if p.Sizing != nil {
			errs = append(errs, validateSizing(name, p, c.Provider.Type)...)
		}
		if p.ResetOnIdle && c.Provider.Type == "static" {
			add("profiles.%s.resetOnIdle needs a provider that launches engines (kubernetes or process): the gateway "+
				"stops an engine whose reset fails", name)
		}
		for k := range p.Settings {
			if !isIdentifier(k) {
				add("profiles.%s.settings: %q is not a valid setting name", name, k)
			}
		}
	}

	c.validateQueryTimeouts(add)

	if c.HA.Enabled && c.Provider.Type != "kubernetes" {
		add("ha.enabled requires provider.type=kubernetes")
	}
	if len(c.Server.PreviousSessionKeyFiles) > 0 && c.Server.SessionKeyFile == "" && os.Getenv("QUACKMUX_SESSION_KEY") == "" {
		add("server.previousSessionKeyFiles needs a current session key (server.sessionKeyFile or QUACKMUX_SESSION_KEY)")
	}
	for i, f := range c.Server.PreviousSessionKeyFiles {
		if strings.TrimSpace(f) == "" {
			add("server.previousSessionKeyFiles[%d] is empty", i)
		}
	}
	if c.HA.Enabled && c.Server.SessionKeyFile == "" && os.Getenv("QUACKMUX_SESSION_KEY") == "" {
		add("ha.enabled requires a shared session key (server.sessionKeyFile or QUACKMUX_SESSION_KEY)")
	}
	if d := c.Server.DrainTimeout.Duration; d < 0 {
		field := "server.drainTimeout"
		if c.Server.drainTimeoutFromAlias {
			field = "server.shutdownTimeout"
		}
		add("%s must not be negative", field)
	}
	if c.HA.DeregistrationDelay.Duration < 0 {
		add("ha.deregistrationDelay must not be negative")
	}
	if d := c.HA.HandoverTimeout.Duration; d <= 0 || d >= MaxHandoverTimeout {
		// Clients that pin ssl_fingerprint give up on a request after
		// http_timeout, 30s by default.
		add("ha.handoverTimeout (%s) must be positive and below %s, the http_timeout of clients that pin ssl_fingerprint",
			d, MaxHandoverTimeout)
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		add("log.level must be debug, info, warn or error")
	}
	return errors.Join(errs...)
}

// validatePersistence checks a profile with persistence: only keys that are
// reused (USER, GROUP, SERVER) and only one engine per key.
func validatePersistence(name string, p Profile, providerType string) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	ps := p.Persistence
	if providerType != "kubernetes" {
		add("profiles.%s.persistence needs provider.type kubernetes", name)
	}
	if len(p.AllowedShareLevels) == 0 {
		add("profiles.%s.allowedShareLevels must be set with persistence (USER, GROUP and/or SERVER)", name)
	}
	for _, l := range p.AllowedShareLevels {
		if strings.EqualFold(l, "CONNECTION") {
			add("profiles.%s.allowedShareLevels: CONNECTION cannot be used with persistence (every session would get a volume of its own)", name)
		}
	}
	if len(p.AllowedSubdomains) == 0 {
		add("profiles.%s.allowedSubdomains must be set with persistence (every subdomain gets volumes of its own)", name)
	}
	if p.Pool.Size != 1 {
		add("profiles.%s.pool.size must be 1 with persistence (only one engine may open the data of a key)", name)
	}
	if p.WarmPool.Size != 0 {
		add("profiles.%s.warmPool.size must be 0 with persistence (warm engines serve CONNECTION sessions)", name)
	}
	if ps.Size.Sign() <= 0 {
		add("profiles.%s.persistence.size is required (for example 10Gi)", name)
	}
	switch ps.AccessMode {
	case corev1.ReadWriteOncePod, corev1.ReadWriteOnce:
	default:
		add("profiles.%s.persistence.accessMode must be ReadWriteOncePod or ReadWriteOnce, got %q", name, ps.AccessMode)
	}
	if mp := ps.MountPath; !path.IsAbs(mp) || path.Clean(mp) != mp || mp == "/" || mp == "/tmp" {
		add("profiles.%s.persistence.mountPath %q must be a clean absolute path other than / and /tmp", name, mp)
	}
	return errs
}

func isIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

// EngineIdleTimeout resolves the idle timeout for a share level and profile.
// A profile's idleTimeout applies to its USER, GROUP and SERVER engines;
// CONNECTION engines keep engine.idleTimeout.CONNECTION (default: they end
// with their session), since no other session can ever use them.
func (c *Config) EngineIdleTimeout(level, profile string) time.Duration {
	level = strings.ToUpper(level)
	if p, ok := c.Profiles[profile]; ok && p.IdleTimeout != nil && level != "CONNECTION" {
		return p.IdleTimeout.Duration
	}
	return c.Engine.IdleTimeout[level].Duration
}

// ProfileLimitScope returns the profile whose maxEngines (or, with perUser,
// maxEnginesPerUser) applies to profile: the profile itself, or the profile
// of its extends chain that sets the limit. The engines of all profiles
// with the same scope count against the limit together, so that a profile
// that only extends another one (a transitional name, a variant on other
// nodes) does not get a budget of its own.
func (c *Config) ProfileLimitScope(profile string, perUser bool) string {
	p := c.Profiles[profile]
	scope := p.maxEnginesScope
	if perUser {
		scope = p.maxEnginesPerUserScope
	}
	if scope == "" {
		return profile
	}
	return scope
}

// EngineStartupTimeout resolves the startup timeout for a profile.
func (c *Config) EngineStartupTimeout(profile string) time.Duration {
	if p, ok := c.Profiles[profile]; ok && p.StartupTimeout != nil {
		return p.StartupTimeout.Duration
	}
	return c.Engine.StartupTimeout.Duration
}

// DefaultGatewayTimeout is the lower bound of engine.gatewayTimeout's
// default, MinGatewayTimeout the smallest value accepted (0 aside): an
// engine sees a renewal only after the kubelet has updated its downward API
// file (up to about a minute) and its next check (30s), on top of the
// renewal interval (1 min for short deadlines).
const (
	DefaultGatewayTimeout = 2 * time.Hour
	MinGatewayTimeout     = 5 * time.Minute
)

// EngineGatewayTimeout resolves the gateway deadline of a profile's engines
// (0: none).
func (c *Config) EngineGatewayTimeout(profile string) time.Duration {
	if p, ok := c.Profiles[profile]; ok && p.GatewayTimeout != nil {
		return p.GatewayTimeout.Duration
	}
	return c.Engine.GatewayTimeout.Duration
}

// GatewayTimeouts returns the distinct gateway deadlines in use above 0
// (engine.gatewayTimeout and the profile overrides), sorted.
func (c *Config) GatewayTimeouts() []time.Duration {
	var out []time.Duration
	if d := c.Engine.GatewayTimeout.Duration; d > 0 {
		out = append(out, d)
	}
	for _, p := range c.Profiles {
		if p.GatewayTimeout != nil && p.GatewayTimeout.Duration > 0 {
			out = append(out, p.GatewayTimeout.Duration)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// GatewayRenewInterval is how often the gateway renews a deadline of
// timeout: a twelfth of it, from 1 min to 10 min. An engine therefore stops
// between timeout - interval and timeout after the last gateway is gone.
func GatewayRenewInterval(timeout time.Duration) time.Duration {
	return min(max(timeout/12, time.Minute), 10*time.Minute)
}

// EngineMaxLifetime resolves the max lifetime for a profile.
func (c *Config) EngineMaxLifetime(profile string) time.Duration {
	if p, ok := c.Profiles[profile]; ok && p.MaxLifetime != nil {
		return p.MaxLifetime.Duration
	}
	return c.Engine.MaxLifetime.Duration
}
