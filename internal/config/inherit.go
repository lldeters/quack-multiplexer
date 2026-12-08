package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/yaml"
)

// resolveProfiles applies profileDefaults and profiles.<name>.extends to a
// configuration file and returns it as JSON, or nil when the file has
// neither profiles nor profileDefaults. It works on the decoded document,
// before the typed decoding, so that every field of a profile is inherited
// the same way, with the merge rules of the Helm chart's config values (a
// JSON merge patch, RFC 7386):
//
//   - maps are merged key by key (settings, labels, resources.limits, ...),
//   - every other value (strings, numbers, lists) replaces the inherited one,
//   - null removes the inherited value (cpu: null drops a CPU limit).
//
// A profile is profileDefaults, then the profiles of its extends chain from
// the root down, then the profile itself, each merged over the previous
// result. A profile that is null is removed, like a null in the Helm values.
func resolveProfiles(raw []byte) ([]byte, error) {
	j, err := yaml.YAMLToJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.UseNumber()
	var root map[string]any
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	rawProfiles, hasProfiles := root["profiles"]
	rawDefaults, hasDefaults := root["profileDefaults"]
	if !hasProfiles && !hasDefaults {
		return nil, nil
	}
	// The typed decoding has checked the types already: profiles is a map
	// (or null) of maps (or null), profileDefaults a map (or null), extends
	// a string (or null).
	profiles, _ := rawProfiles.(map[string]any)
	defaults, _ := rawDefaults.(map[string]any)

	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	resolved := make(map[string]any, len(profiles))
	for _, name := range names {
		own, ok := profiles[name].(map[string]any)
		if !ok {
			continue // null: removed
		}
		chain, err := extendsChain(name, profiles)
		if err != nil {
			return nil, err
		}
		var out any = deepCopyJSON(defaults)
		if out == nil {
			out = map[string]any{}
		}
		for _, n := range chain {
			out = mergePatch(out, profiles[n])
		}
		m := out.(map[string]any)
		// extends names the profile's own parent, not an ancestor's.
		delete(m, "extends")
		if parent, _ := own["extends"].(string); parent != "" {
			m["extends"] = parent
		}
		resolved[name] = m
	}
	if hasProfiles {
		root["profiles"] = resolved
	}
	return json.Marshal(root)
}

// extendsChain returns the profiles that make up profile name, from the
// root of its extends chain to the profile itself.
func extendsChain(name string, profiles map[string]any) ([]string, error) {
	chain := []string{name}
	for cur := name; ; {
		own, _ := profiles[cur].(map[string]any)
		parent, _ := own["extends"].(string)
		if parent == "" {
			break
		}
		if p, ok := profiles[parent].(map[string]any); !ok || p == nil {
			return nil, fmt.Errorf("profiles.%s.extends: profile %q is not defined", cur, parent)
		}
		if i := slices.Index(chain, parent); i >= 0 {
			cycle := append(slices.Clone(chain[i:]), parent)
			return nil, fmt.Errorf("profiles.%s.extends: the profiles %s extend each other in a cycle",
				name, strings.Join(cycle, " -> "))
		}
		chain = append(chain, parent)
		cur = parent
	}
	slices.Reverse(chain)
	return chain, nil
}

// mergePatch merges patch over target as a JSON merge patch (RFC 7386) and
// returns the result. It does not modify patch; target is modified in place
// when it is a map.
func mergePatch(target, patch any) any {
	p, ok := patch.(map[string]any)
	if !ok {
		return deepCopyJSON(patch)
	}
	t, ok := target.(map[string]any)
	if !ok {
		t = map[string]any{}
	}
	for k, v := range p {
		if v == nil {
			delete(t, k)
			continue
		}
		t[k] = mergePatch(t[k], v)
	}
	return t
}

// deepCopyJSON copies a decoded JSON value (maps, lists, scalars).
func deepCopyJSON(v any) any {
	switch v := v.(type) {
	case map[string]any:
		if v == nil {
			return nil
		}
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = deepCopyJSON(e)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = deepCopyJSON(e)
		}
		return out
	default:
		return v
	}
}
