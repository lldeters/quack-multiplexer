package config

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// attachDetachRE finds ATTACH and DETACH statements (and the words in
// comments or strings: a warning, not a parser).
var attachDetachRE = regexp.MustCompile(`(?i)\b(attach|detach)\b`)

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
		if c.Provider.Type == "kubernetes" {
			warnings = append(warnings, sizeWarnings(name, c.Profiles[name])...)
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
	return append(warnings, c.queryTimeoutWarnings()...)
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
