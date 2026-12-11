package config

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// attachDetachRE finds ATTACH and DETACH statements (and the words in
// comments or strings: a warning, not a parser).
var attachDetachRE = regexp.MustCompile(`(?i)\b(attach|detach)\b`)

// Text heuristics for the catalog warnings, like attachDetachRE: an Iceberg
// ATTACH (TYPE iceberg) and its eager table resolution, the AWS credential
// chain and the engine hardening that switches off external access.
var (
	attachRE           = regexp.MustCompile(`(?i)\battach\b`)
	icebergTypeRE      = regexp.MustCompile(`(?i)\btype\s+'?iceberg\b`)
	eagerResolutionRE  = regexp.MustCompile(`(?i)\btable_resolution\s+'?eager\b`)
	credentialChainRE  = regexp.MustCompile(`(?i)\bcredential_chain\b`)
	noExternalAccessRE = regexp.MustCompile(`(?i)\benable_external_access\s*(=|\bto\b)\s*'?false\b`)
	lineCommentRE      = regexp.MustCompile(`--[^\n]*`)
)

// Text heuristics for the warnings about catalogViews: the configuration
// locked before the init SQL ends, an authorization function set in the
// engine SQL, and authorize.sql read in the post-start SQL.
var (
	lockConfigurationRE = regexp.MustCompile(`(?i)\block_configuration\s*(=|\bto\b)\s*'?true\b`)
	authorizationFuncRE = regexp.MustCompile(`(?i)\bquack_authorization_function\s*(?:=|\bto\b)\s*'([^']*)'`)
	authorizeSQLRE      = regexp.MustCompile(`(?i)\bauthorize\.sql\b`)
)

// catalogViewsFunctions are the authorization functions that catalog views
// extend, and their extended variants (engine.catalogViewsSelectSQL).
var catalogViewsFunctions = []string{
	"quack_nop_authorization", "quackmux_authorize", "quackmux_authorize_listing",
	"quackmux_authorize_views", "quackmux_authorize_views_hardened", "quackmux_authorize_listing_views",
}

// Warnings returns what is valid but probably not meant, as sentences for
// "quackmux validate" and the start-up log.
func (c *Config) Warnings() []string {
	_, warnings := c.checkDefaults()
	names := make([]string, 0, len(c.Profiles))
	for name := range c.Profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		warnings = append(warnings, profileLimitWarnings(name, c.Profiles[name])...)
		if p := c.Profiles[name]; p.ResetOnIdle && len(p.AllowedShareLevels) > 0 &&
			!slices.ContainsFunc(p.AllowedShareLevels, func(l string) bool { return !strings.EqualFold(l, "CONNECTION") }) {
			warnings = append(warnings, fmt.Sprintf("profiles.%s.resetOnIdle has no effect: the profile allows only "+
				"CONNECTION engines, which end with their session", name))
		}
		if p := c.Profiles[name]; p.ResetOnIdle && attachDetachRE.MatchString(p.PostStartSQL) {
			warnings = append(warnings, fmt.Sprintf("profiles.%s.postStartSQL attaches or detaches databases: with "+
				"resetOnIdle the gateway lists the databases of an engine as soon as it answers, perhaps before its "+
				"post-start SQL ran, and a reset then detaches what the post-start SQL attached or fails; attach in "+
				"initSQL instead", name))
		}
		if c.Provider.Type != "static" { // static ignores the engine SQL (staticProfileWarnings)
			warnings = append(warnings, catalogWarnings(name, c.Profiles[name])...)
			warnings = append(warnings, catalogViewsWarnings(name, c.Profiles[name])...)
		}
		if c.Provider.Type == "kubernetes" {
			warnings = append(warnings, sizeWarnings(name, c.Profiles[name])...)
			warnings = append(warnings, sizingWarnings(name, c.Profiles[name])...)
			warnings = append(warnings, extensionWarnings(name, c.Profiles[name])...)
			warnings = append(warnings, catalogViewsEnvWarnings(name, c.Profiles[name])...)
		}
	}
	for _, name := range names {
		p := c.Profiles[name]
		ps := p.Persistence
		if ps == nil {
			continue
		}
		if c.Auth.Mode == "none" {
			warnings = append(warnings, fmt.Sprintf("profiles.%s.persistence with auth.mode none: every client "+
				"chooses its user name, so it can open the data volume of any user and create new volumes "+
				"without bound (one per name); use authentication outside development", name))
		}
		// A file on the volume persists; ":memory:" or a path elsewhere does
		// not, unless the init SQL attaches files on the volume.
		if db := path.Clean(p.Database); !strings.HasPrefix(db, ps.MountPath+"/") && !strings.Contains(p.InitSQL, ps.MountPath) {
			warnings = append(warnings, fmt.Sprintf("profiles.%s.database %q is not on the data volume (%s): its "+
				"tables are lost when the engine ends; without database the engine uses %s",
				name, p.Database, ps.MountPath, path.Join(ps.MountPath, DefaultPersistentDatabase)))
		}
	}
	if c.Provider.Type == "static" {
		for _, name := range names {
			warnings = append(warnings, staticProfileWarnings(name, c.Profiles[name])...)
		}
	}
	if c.Provider.Type == "kubernetes" {
		warnings = append(warnings, c.gatewayTimeoutWarnings(names)...)
	}
	warnings = append(warnings, c.sizeDefaultWarnings()...)
	warnings = append(warnings, c.handoverWarnings()...)
	warnings = append(warnings, c.shutdownWarnings()...)
	return append(warnings, c.queryTimeoutWarnings()...)
}

// AutoscalerGraceCap is the longest grace period that the cluster autoscaler
// gives a pod it evicts to remove a node (--max-graceful-termination-sec,
// default 600s); the kubelet kills the gateway then.
const AutoscalerGraceCap = 600 * time.Second

// shutdownMargin is added to the shutdown budget for the comparison with
// AutoscalerGraceCap: the end of the process after the drain.
const shutdownMargin = 10 * time.Second

// LabelRemovalTimeout bounds the removal of the leader label at the end of
// the handover of a leader that shuts down (ha.Labeler.Close); it normally
// takes milliseconds. The shutdown budget counts it.
const LabelRemovalTimeout = 2 * time.Second

// longDrainWithoutHA is the longest server.drainTimeout without leader
// election that gets no warning.
const longDrainWithoutHA = time.Minute

// ShutdownBudget is how long the gateway may take from SIGTERM until it
// ends, as its configuration bounds it: server.drainTimeout, with ha.enabled
// plus what comes before it: ha.handoverTimeout (the release of the lease and
// the wait for the successor), the removal of the leader label
// (LabelRemovalTimeout) and ha.deregistrationDelay. The grace period of the
// pod must be longer (the Helm chart adds 15s).
func (c *Config) ShutdownBudget() time.Duration {
	d := c.Server.DrainTimeout.Duration
	if c.HA.Enabled {
		d += c.HA.HandoverTimeout.Duration + LabelRemovalTimeout + c.HA.DeregistrationDelay.Duration
	}
	return d
}

// ShutdownBudgetSum names the sum of ShutdownBudget for messages.
func (c *Config) ShutdownBudgetSum() string {
	if c.HA.Enabled {
		return fmt.Sprintf("ha.handoverTimeout + %s + ha.deregistrationDelay + server.drainTimeout", LabelRemovalTimeout)
	}
	return "server.drainTimeout"
}

// acquireJitter is how many times ha.retryPeriod may pass at most between
// two attempts of a follower to take the lease over: client-go waits
// retryPeriod times up to 1 + leaderelection.JitterFactor (1.2).
const acquireJitter = 2.2

// handoverStartup is a margin for what a follower needs after it took the
// lease over until the leader that hands over sees it serve: the sync of
// its engine registry, its label, its readiness and the peer poll.
const handoverStartup = 3 * time.Second

// handoverWarnings warns, with leader election, about an ha.handoverTimeout
// too short for the leader election to hand over within it. A leader that
// shuts down releases the lease; a follower takes it over only at its next
// attempt, up to acquireJitter x ha.retryPeriod later, and then starts up.
// The leader waits for it at most ha.handoverTimeout and then refuses the
// requests it holds.
func (c *Config) handoverWarnings() []string {
	h := c.HA
	if !h.Enabled {
		return nil
	}
	jitter := float64(acquireJitter)
	need := time.Duration(jitter*float64(h.RetryPeriod.Duration)) + handoverStartup
	if h.HandoverTimeout.Duration >= need {
		return nil
	}
	need = need.Round(100 * time.Millisecond)
	maxRetry := time.Duration(float64(MaxHandoverTimeout-handoverStartup) / jitter).Truncate(100 * time.Millisecond)
	fix := fmt.Sprintf("raise ha.handoverTimeout to at least %s or shorten ha.retryPeriod", need)
	if need >= MaxHandoverTimeout {
		fix = "shorten ha.retryPeriod (with ha.renewDeadline and ha.leaseDuration)"
	}
	return []string{fmt.Sprintf("ha.handoverTimeout (%s) is shorter than 2.2 x ha.retryPeriod (%s) + 3s = %s: after a "+
		"leader that shuts down released the lease, a follower takes it over only at its next attempt, up to 2.2 x "+
		"ha.retryPeriod later, and then needs a few seconds until it serves; the leader waits for it at most "+
		"ha.handoverTimeout, so handovers often give up, and the requests held meanwhile are refused (outcome "+
		"held_timeout); %s. ha.handoverTimeout must stay below %s, so an ha.retryPeriod above about %s never fits",
		h.HandoverTimeout.Duration, h.RetryPeriod.Duration, need, fix, MaxHandoverTimeout, maxRetry)}
}

// shutdownWarnings warns about the deprecated server.shutdownTimeout, about
// a shutdown longer than the cluster autoscaler waits, and about a long
// drain without leader election, which a rollout turns into an outage.
func (c *Config) shutdownWarnings() []string {
	var out []string
	s := c.Server
	if s.drainTimeoutFromAlias {
		out = append(out, fmt.Sprintf("server.shutdownTimeout (%s) is deprecated, rename it to server.drainTimeout: "+
			"it bounds the drain of the requests in flight, which starts when the Quack listener closes (with "+
			"ha.enabled after the handover)", s.ShutdownTimeout.Duration))
	} else if s.ShutdownTimeout.IsSet() {
		out = append(out, fmt.Sprintf("server.shutdownTimeout (%s) is ignored, server.drainTimeout (%s) applies: "+
			"remove server.shutdownTimeout, the deprecated name of server.drainTimeout", s.ShutdownTimeout.Duration,
			s.DrainTimeout.Duration))
	}
	if c.Provider.Type != "kubernetes" {
		return out
	}
	if total := c.ShutdownBudget() + shutdownMargin; total > AutoscalerGraceCap {
		sum := c.ShutdownBudgetSum() + " + 10s"
		out = append(out, fmt.Sprintf("the gateway may take %s to shut down (%s), more than the %s to which the "+
			"cluster autoscaler caps the grace period when it removes a node (--max-graceful-termination-sec): "+
			"requests that still run then are cut off; shorten server.drainTimeout", total, sum, AutoscalerGraceCap))
	}
	if d := s.DrainTimeout.Duration; !c.HA.Enabled && d > longDrainWithoutHA {
		out = append(out, fmt.Sprintf("server.drainTimeout (%s) is long for a gateway without leader election: a "+
			"rollout (strategy Recreate) starts the new gateway only once the old one has ended, so every second of "+
			"the drain is an outage for all clients; use ha.enabled for long drains, a successor then serves while "+
			"the old gateway drains", d))
	}
	return out
}

// catalogWarnings warns about engine SQL that attaches an Iceberg catalog
// without TABLE_RESOLUTION 'eager' and without catalogViews (DuckDB 2.0 lists
// its tables with a placeholder column of type UNKNOWN, and every Quack
// ATTACH to the engine fails on it) and about the AWS credential chain on an
// engine that switches off external access (DuckDB then refuses the
// provider, also when the secret refreshes its expired credentials).
func catalogWarnings(name string, p Profile) []string {
	var out []string
	initSQL, postStartSQL := lineCommentRE.ReplaceAllString(p.InitSQL, ""), lineCommentRE.ReplaceAllString(p.PostStartSQL, "")
	for _, f := range []struct{ field, sql string }{{"initSQL", initSQL}, {"postStartSQL", postStartSQL}} {
		if p.CatalogViews {
			break
		}
		for stmt := range strings.SplitSeq(f.sql, ";") {
			if attachRE.MatchString(stmt) && icebergTypeRE.MatchString(stmt) && !eagerResolutionRE.MatchString(stmt) {
				out = append(out, fmt.Sprintf("profiles.%s.%s attaches an Iceberg catalog without "+
					"TABLE_RESOLUTION 'eager': DuckDB lists its tables with a column of type UNKNOWN, and every "+
					"Quack ATTACH to the engine fails (\"Type with name UNKNOWN does not exist\"); set "+
					"profiles.%s.catalogViews: true", name, f.field, name))
				break
			}
		}
	}
	all := initSQL + "\n" + postStartSQL
	if credentialChainRE.MatchString(all) && noExternalAccessRE.MatchString(all) {
		out = append(out, fmt.Sprintf("profiles.%s uses PROVIDER credential_chain and sets enable_external_access "+
			"= false: DuckDB refuses the credential chain once external access is off, so the secret cannot "+
			"refresh its credentials, and catalog and object store requests fail once they expire", name))
	}
	return out
}

// catalogViewsWarnings warns about engine SQL that keeps catalogViews from
// working: a configuration locked before the authorization function is
// selected after the init SQL, or an authorization function that catalog
// views cannot extend, in the init SQL or in settings (the engine does not
// start), and an authorization function set in the post-start SQL (it
// replaces the one with catalog views).
func catalogViewsWarnings(name string, p Profile) []string {
	if !p.CatalogViews {
		return nil
	}
	var out []string
	initSQL, postStartSQL := lineCommentRE.ReplaceAllString(p.InitSQL, ""), lineCommentRE.ReplaceAllString(p.PostStartSQL, "")
	if lock, _ := settingValue(p.Settings, "lock_configuration"); lockConfigurationRE.MatchString(initSQL) ||
		strings.EqualFold(strings.TrimSpace(lock), "true") {
		out = append(out, fmt.Sprintf("profiles.%s locks the configuration (lock_configuration) in settings or "+
			"initSQL: with catalogViews the engine selects its authorization function after the init SQL and "+
			"does not start; set lock_configuration in postStartSQL", name))
	}
	for _, m := range authorizationFuncRE.FindAllStringSubmatch(initSQL, -1) {
		if !slices.Contains(catalogViewsFunctions, m[1]) {
			out = append(out, fmt.Sprintf("profiles.%s.initSQL sets quack_authorization_function = '%s': "+
				"catalogViews extends only quackmux_authorize and quackmux_authorize_listing "+
				"(images/engine/authorize.sql), so the engine does not start", name, m[1]))
			break
		}
	}
	// Settings come first in the engine's init SQL (engine.RenderInitSQL):
	// the function they set is the one that catalog views extend, unless the
	// init SQL sets one itself or reads authorize.sql, which sets
	// quackmux_authorize. The value is compared as written: the engine
	// compares it byte for byte (engine.catalogViewsSelectSQL).
	if fn, ok := settingValue(p.Settings, "quack_authorization_function"); ok && !slices.Contains(catalogViewsFunctions, fn) &&
		!authorizationFuncRE.MatchString(initSQL) && !authorizeSQLRE.MatchString(initSQL) {
		out = append(out, fmt.Sprintf("profiles.%s.settings sets quack_authorization_function = '%s': "+
			"catalogViews extends only quackmux_authorize and quackmux_authorize_listing "+
			"(images/engine/authorize.sql), so the engine does not start", name, fn))
	}
	if authorizationFuncRE.MatchString(postStartSQL) || authorizeSQLRE.MatchString(postStartSQL) {
		out = append(out, fmt.Sprintf("profiles.%s.postStartSQL sets the authorization function: it replaces the "+
			"one of catalogViews, which the engine selects after the init SQL; read authorize.sql and choose "+
			"the function in initSQL", name))
	}
	return out
}

// settingValue returns the value of the setting name in settings, whose
// names DuckDB compares case-insensitively. Of several spellings the last in
// sorted order wins, as in the engine's init SQL (engine.RenderInitSQL sets
// them in that order).
func settingValue(settings map[string]string, name string) (string, bool) {
	var key string
	for k := range settings {
		if strings.EqualFold(k, name) && k > key {
			key = k
		}
	}
	if key == "" {
		return "", false
	}
	return settings[key], true
}

// engineSQLFileEnv are the variables of the engine image
// (images/engine/entrypoint.sh, build_bootstrap) that add init and
// post-start SQL from a file. They are not part of the engine container
// contract, so a profile may set them through env. The process provider
// drops QUACKMUX_* variables of a profile and does not run the image.
var engineSQLFileEnv = []string{"QUACKMUX_INIT_SQL_FILE", "QUACKMUX_POST_START_SQL_FILE"}

// catalogViewsEnvWarnings warns about a profile with catalogViews whose
// engine container gets SQL from a file through env, its own or that of the
// engine container of its podTemplate (provider kubernetes): the engine image
// runs that SQL after the init SQL of the gateway, which selects the
// authorization function with catalog views last. If the file sets another
// function or reads authorize.sql, it replaces that one, and validate cannot
// read the file.
func catalogViewsEnvWarnings(name string, p Profile) []string {
	if !p.CatalogViews {
		return nil
	}
	type source struct {
		field string
		env   []corev1.EnvVar
	}
	var sources []source
	if t := p.PodTemplate; t != nil {
		for _, c := range t.Spec.Containers {
			if c.Name == engineContainerName {
				sources = append(sources, source{"podTemplate (container " + engineContainerName + ")", c.Env})
			}
		}
	}
	sources = append(sources, source{"env", p.Env})
	var out []string
	for _, v := range engineSQLFileEnv {
		// The last entry wins: the profile's env after the template's, as
		// the Kubernetes provider merges them.
		field, set := "", false
		for _, s := range sources {
			for _, e := range s.env {
				if e.Name == v {
					field, set = s.field, e.Value != "" || e.ValueFrom != nil
				}
			}
		}
		if set {
			out = append(out, fmt.Sprintf("profiles.%s.%s sets %s: with catalogViews the engine runs the SQL of "+
				"that file after the init SQL of the gateway, which selects the authorization function with catalog "+
				"views last; if the file sets quack_authorization_function or reads authorize.sql, it replaces that "+
				"function and Quack clients fail again on tables they cannot bind; validate cannot read the file, "+
				"so move its SQL into initSQL and postStartSQL or check it", name, field, v))
		}
	}
	return out
}

// gatewayDeadlineSlack covers the delay until an engine sees a renewed
// deadline (the kubelet updates the downward API file, the engine reads it
// every 30s).
const gatewayDeadlineSlack = 2 * time.Minute

// gatewayTimeoutWarnings warns about gateway deadlines (engine.gatewayTimeout
// and the profile overrides) short enough that an engine may stop itself
// after a gateway outage while sessions could still come back: a session
// lives on its engine as long as its engine lease
// (session.backendHeartbeatTimeout).
func (c *Config) gatewayTimeoutWarnings(names []string) []string {
	lease := c.Session.BackendHeartbeatTimeout.Duration + c.Session.HeartbeatGrace.Duration
	check := func(field string, d time.Duration) string {
		if d <= 0 || d-GatewayRenewInterval(d)-gatewayDeadlineSlack > lease {
			return ""
		}
		return fmt.Sprintf("%s (%s) is short: after a gateway outage an engine may stop itself %s after the "+
			"gateway's last renewal, while its sessions could come back for %s (session.backendHeartbeatTimeout plus "+
			"heartbeatGrace); use at least %s", field, d, d-GatewayRenewInterval(d), lease,
			shortestSafeGatewayTimeout(lease))
	}
	var warnings []string
	if w := check("engine.gatewayTimeout", c.Engine.GatewayTimeout.Duration); w != "" {
		warnings = append(warnings, w)
	}
	for _, name := range names {
		if g := c.Profiles[name].GatewayTimeout; g != nil {
			if w := check("profiles."+name+".gatewayTimeout", g.Duration); w != "" {
				warnings = append(warnings, w)
			}
		}
	}
	return warnings
}

// shortestSafeGatewayTimeout returns the shortest whole-minute gateway
// timeout that the check of gatewayTimeoutWarnings accepts for the lease. The
// renewal interval grows with the timeout, so the interval of the timeout
// being checked does not tell.
func shortestSafeGatewayTimeout(lease time.Duration) time.Duration {
	d := ceilMinute(lease + gatewayDeadlineSlack + time.Minute)
	for d-GatewayRenewInterval(d)-gatewayDeadlineSlack <= lease {
		d += time.Minute
	}
	return d
}

// ceilMinute rounds d up to a whole minute.
func ceilMinute(d time.Duration) time.Duration {
	if r := d.Truncate(time.Minute); r < d {
		return r + time.Minute
	}
	return d
}

// profileLimitWarnings warns about engine limits of a profile that its own
// pools never let it reach or that leave no room for engines of its own.
func profileLimitWarnings(name string, p Profile) []string {
	var out []string
	if p.MaxEngines > 0 && p.WarmPool.Size >= p.MaxEngines {
		out = append(out, fmt.Sprintf("profiles.%s.warmPool.size (%d) is not below maxEngines (%d): warm engines "+
			"count towards the limit, so only CONNECTION sessions that claim a warm engine get one", name,
			p.WarmPool.Size, p.MaxEngines))
	}
	if p.MaxEnginesPerUser > 0 && p.Pool.Size > p.MaxEnginesPerUser {
		out = append(out, fmt.Sprintf("profiles.%s.pool.size (%d) is above maxEnginesPerUser (%d): the sessions "+
			"of one key spread over %d engines, and those beyond the limit are refused", name, p.Pool.Size,
			p.MaxEnginesPerUser, p.Pool.Size))
	}
	return out
}

// staticProfileWarnings warns about the fields of a profile that only take
// effect when the gateway starts the engines itself. Static engines are
// started elsewhere and run their own init and post-start SQL; a hardening
// in postStartSQL would silently be missing.
func staticProfileWarnings(name string, p Profile) []string {
	var out []string
	add := func(field, variable string) {
		out = append(out, fmt.Sprintf("profiles.%s.%s has no effect with provider.type static: the gateway does not "+
			"start these engines; set %s on the engines instead", name, field, variable))
	}
	if len(p.Settings) > 0 {
		add("settings", "QUACKMUX_INIT_SQL")
	}
	if strings.TrimSpace(p.InitSQL) != "" {
		add("initSQL", "QUACKMUX_INIT_SQL")
	}
	if strings.TrimSpace(p.PostStartSQL) != "" {
		add("postStartSQL", "QUACKMUX_POST_START_SQL")
	}
	if p.CatalogViews {
		out = append(out, fmt.Sprintf("profiles.%s.catalogViews has no effect with provider.type static: the "+
			"gateway does not start these engines; create the macros of catalog views in their init SQL "+
			"instead (deploy/kubernetes/README.md)", name))
	}
	return out
}

// defaultsContext is the routing that a session without options gets: the
// global defaults, or those of an override for the users it matches (each
// field falls back to the global default).
type defaultsContext struct {
	field     string // "defaults" or "overrides[i].defaults"
	level     string
	profile   string
	subdomain string
	override  *Override
}

// defaultContexts lists the defaults that some session can get. Overrides
// after one that matches every user ("*") never apply, and neither do the
// global defaults then.
func (c *Config) defaultContexts() []defaultsContext {
	pick := func(v, def string) string {
		if v != "" {
			return v
		}
		return def
	}
	var out []defaultsContext
	everyone := false
	for i := range c.Overrides {
		o := &c.Overrides[i]
		out = append(out, defaultsContext{
			field:     fmt.Sprintf("overrides[%d].defaults", i),
			level:     strings.ToUpper(pick(o.Defaults.ShareLevel, c.Defaults.ShareLevel)),
			profile:   pick(o.Defaults.Profile, c.Defaults.Profile),
			subdomain: strings.ToLower(pick(o.Defaults.Subdomain, c.Defaults.Subdomain)),
			override:  o,
		})
		for _, u := range o.Users {
			everyone = everyone || u == "*"
		}
		if everyone {
			return out
		}
	}
	return append(out, defaultsContext{
		field: "defaults", level: strings.ToUpper(c.Defaults.ShareLevel), profile: c.Defaults.Profile,
		subdomain: strings.ToLower(c.Defaults.Subdomain),
	})
}

// checkDefaults finds defaults that the rules refuse: every session without
// the option would be denied. For profiles with persistence and for
// allowedSubdomains, which are newer than the other rules, that is an
// error; otherwise a warning, since such configurations were accepted
// before.
func (c *Config) checkDefaults() (errs []error, warnings []string) {
	for _, d := range c.defaultContexts() {
		p, ok := c.Profiles[d.profile]
		if !ok {
			continue // reported by Validate
		}
		if len(p.AllowedShareLevels) > 0 && !containsFold(p.AllowedShareLevels, d.level) {
			msg := fmt.Sprintf("%s: share level %s is not in profiles.%s.allowedShareLevels (%s), so every session "+
				"without the share_level option is refused", d.field, d.level, d.profile, strings.Join(p.AllowedShareLevels, ", "))
			if p.Persistence != nil {
				errs = append(errs, fmt.Errorf("%s", msg))
			} else {
				warnings = append(warnings, msg)
			}
		}
		if d.level != "CONNECTION" && len(p.AllowedSubdomains) > 0 && !slices.Contains(p.AllowedSubdomains, d.subdomain) {
			errs = append(errs, fmt.Errorf("%s: subdomain %q is not in profiles.%s.allowedSubdomains (%s), so every "+
				"session without the subdomain option is refused", d.field, d.subdomain, d.profile,
				strings.Join(p.AllowedSubdomains, ", ")))
		}
		if o := d.override; o != nil {
			if len(o.AllowedShareLevels) > 0 && !containsFold(o.AllowedShareLevels, d.level) {
				warnings = append(warnings, fmt.Sprintf("%s: share level %s is not in the allowedShareLevels of the "+
					"override (%s), so every session of its users without the share_level option is refused",
					d.field, d.level, strings.Join(o.AllowedShareLevels, ", ")))
			}
			if len(o.AllowedProfiles) > 0 && !slices.Contains(o.AllowedProfiles, d.profile) {
				warnings = append(warnings, fmt.Sprintf("%s: profile %q is not in the allowedProfiles of the override "+
					"(%s), so every session of its users without the profile option is refused",
					d.field, d.profile, strings.Join(o.AllowedProfiles, ", ")))
			}
		}
	}
	return errs, warnings
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}
