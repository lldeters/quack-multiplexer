package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"sigs.k8s.io/yaml"
)

// resolution is the result of resolveProfiles.
type resolution struct {
	// json is the configuration with the profiles resolved, nil when the
	// file has neither profiles nor profileDefaults.
	json []byte
	// scopes holds, per profile, the profiles whose maxEngines and
	// maxEnginesPerUser it inherits (see Config.ProfileLimitScope).
	scopes map[string]limitScopes
}

// limitScopes names the profile that sets a profile's maxEngines and the one
// that sets its maxEnginesPerUser: the profile itself or one it extends.
type limitScopes struct {
	maxEngines, maxEnginesPerUser string
}

// resolveProfiles applies profileDefaults and profiles.<name>.extends to a
// configuration file. It works on the decoded document, before the typed
// decoding, so that every field of a profile is inherited the same way,
// with the merge rules of the Helm chart's config values (a JSON merge
// patch, RFC 7386):
//
//   - maps are merged key by key (settings, labels, resources.limits, ...),
//   - every other value (strings, numbers, lists) replaces the inherited one,
//   - null removes the inherited value (cpu: null drops a CPU limit).
//
// A profile is profileDefaults, then the profiles of its extends chain from
// the root down, then the profile itself, each merged over the previous
// result. A profile that is null is removed, like a null in the Helm values.
// Without any profile left, the implicit profile "default" is
// profileDefaults.
//
// extends holds the parent of every profile as the typed decoding of the
// file read it (a number or a key in another case included).
func resolveProfiles(raw []byte, extends map[string]string) (*resolution, error) {
	j, err := yaml.YAMLToJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	// The typed decoding matches field names regardless of case; the merge
	// must see the names it maps them to, or "Image" in a profile and
	// "image" in profileDefaults would be two keys.
	doc, err = canonicalKeys(doc, reflect.TypeFor[Config](), "")
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	root, _ := doc.(map[string]any)
	rawProfiles, hasProfiles := root["profiles"]
	rawDefaults, hasDefaults := root["profileDefaults"]
	if !hasProfiles && !hasDefaults {
		return &resolution{}, nil
	}
	// The typed decoding has checked the types already: profiles is a map
	// (or null) of maps (or null), profileDefaults a map (or null).
	profiles, _ := rawProfiles.(map[string]any)
	defaults, _ := rawDefaults.(map[string]any)

	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	resolved := make(map[string]any, len(profiles))
	scopes := make(map[string]limitScopes, len(profiles))
	for _, name := range names {
		if _, ok := profiles[name].(map[string]any); !ok {
			continue // null: removed
		}
		chain, err := extendsChain(name, profiles, extends)
		if err != nil {
			return nil, err
		}
		var out any = deepCopyJSON(defaults)
		if out == nil {
			out = map[string]any{}
		}
		var sc limitScopes
		for _, n := range chain {
			p := profiles[n].(map[string]any)
			out = mergePatch(out, p)
			sc.maxEngines = scopeOf(p, "maxEngines", n, sc.maxEngines)
			sc.maxEnginesPerUser = scopeOf(p, "maxEnginesPerUser", n, sc.maxEnginesPerUser)
		}
		m := out.(map[string]any)
		// extends names the profile's own parent, not an ancestor's.
		delete(m, "extends")
		if parent := extends[name]; parent != "" {
			m["extends"] = parent
		}
		resolved[name] = m
		scopes[name] = sc
	}
	if len(resolved) == 0 && defaults != nil {
		// The implicit profile "default" (ApplyDefaults) inherits too.
		resolved[DefaultProfileName] = deepCopyJSON(defaults)
	}
	root["profiles"] = resolved
	out, err := json.Marshal(root)
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	return &resolution{json: out, scopes: scopes}, nil
}

// scopeOf returns the scope of a limit after the profile name of an extends
// chain: name if the profile sets the field, none if it removes it (null),
// else the scope inherited so far.
func scopeOf(p map[string]any, field, name, inherited string) string {
	v, ok := p[field]
	switch {
	case !ok:
		return inherited
	case v == nil:
		return ""
	default:
		return name
	}
}

// extendsChain returns the profiles that make up profile name, from the
// root of its extends chain to the profile itself.
func extendsChain(name string, profiles map[string]any, extends map[string]string) ([]string, error) {
	chain := []string{name}
	for cur := name; ; {
		parent := extends[cur]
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

var jsonUnmarshalerType = reflect.TypeFor[json.Unmarshaler]()

// canonicalKeys renames the keys of a decoded JSON value v to the field
// names of type t that encoding/json would match them to (it matches
// regardless of case), so that the merge sees one key per field. Keys of
// maps (such as settings or labels) are data and stay as they are; values
// that decode themselves (durations, quantities) are left alone, and so are
// keys that match no field (the typed decoding has rejected them already).
// Two keys for the same field are an error.
func canonicalKeys(v any, t reflect.Type, at string) (any, error) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Implements(jsonUnmarshalerType) || reflect.PointerTo(t).Implements(jsonUnmarshalerType) {
		return v, nil
	}
	switch t.Kind() {
	case reflect.Struct:
		m, ok := v.(map[string]any)
		if !ok {
			return v, nil
		}
		fields := jsonFields(t)
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		// Exact names first: encoding/json prefers them.
		slices.SortFunc(keys, func(a, b string) int {
			_, ea := fields.byName[a]
			_, eb := fields.byName[b]
			switch {
			case ea && !eb:
				return -1
			case eb && !ea:
				return 1
			}
			return strings.Compare(a, b)
		})
		out := make(map[string]any, len(m))
		from := make(map[string]string, len(m))
		for _, k := range keys {
			name, ft := fields.match(k)
			if ft == nil {
				name = k
			}
			if prev, dup := from[name]; dup {
				return nil, fmt.Errorf("%s: the keys %q and %q both set the field %q",
					strings.TrimPrefix(at, "."), prev, k, name)
			}
			from[name] = k
			if ft == nil {
				out[name] = m[k]
				continue
			}
			cv, err := canonicalKeys(m[k], ft, at+"."+name)
			if err != nil {
				return nil, err
			}
			out[name] = cv
		}
		return out, nil
	case reflect.Map:
		m, ok := v.(map[string]any)
		if !ok {
			return v, nil
		}
		for k, e := range m {
			cv, err := canonicalKeys(e, t.Elem(), at+"."+k)
			if err != nil {
				return nil, err
			}
			m[k] = cv
		}
		return m, nil
	case reflect.Slice, reflect.Array:
		l, ok := v.([]any)
		if !ok {
			return v, nil
		}
		for i, e := range l {
			cv, err := canonicalKeys(e, t.Elem(), fmt.Sprintf("%s[%d]", at, i))
			if err != nil {
				return nil, err
			}
			l[i] = cv
		}
		return l, nil
	}
	return v, nil
}

// structFields are the JSON fields of a struct type, in the order
// encoding/json considers them.
type structFields struct {
	names  []string
	byName map[string]reflect.Type
}

// match returns the field a JSON key decodes into, as encoding/json picks
// it: the exact name, else the first name that equals it regardless of case.
func (f structFields) match(key string) (string, reflect.Type) {
	if t, ok := f.byName[key]; ok {
		return key, t
	}
	for _, n := range f.names {
		if strings.EqualFold(n, key) {
			return n, f.byName[n]
		}
	}
	return "", nil
}

var fieldCache sync.Map // reflect.Type -> structFields

// jsonFields lists the JSON fields of struct type t, those of embedded
// structs without a name of their own included (an outer field wins).
func jsonFields(t reflect.Type) structFields {
	if f, ok := fieldCache.Load(t); ok {
		return f.(structFields)
	}
	f := structFields{byName: map[string]reflect.Type{}}
	var add func(t reflect.Type, depth int)
	add = func(t reflect.Type, depth int) {
		var embedded []reflect.Type
		for i := range t.NumField() {
			sf := t.Field(i)
			tag := sf.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			if sf.Anonymous && name == "" {
				ft := sf.Type
				for ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					embedded = append(embedded, ft)
					continue
				}
			}
			if !sf.IsExported() {
				continue
			}
			if name == "" {
				name = sf.Name
			}
			if _, ok := f.byName[name]; !ok {
				f.byName[name] = sf.Type
				f.names = append(f.names, name)
			}
		}
		if depth < 8 {
			for _, et := range embedded {
				add(et, depth+1)
			}
		}
	}
	add(t, 0)
	fieldCache.Store(t, f)
	return f
}
