// Package crdcontract checks that the structs this engine decodes Aktis
// custom resources into only name fields the CRDs actually have.
//
// The engine and core-controller are separate Go modules: the engine reads
// CRs as unstructured JSON into its own structs instead of importing the API
// types. Nothing else ties those structs to the schema, so a field the engine
// reads from the wrong place decodes as empty, silently. That is how
// AgentRevision identity providers were read from spec.identity while
// core-controller writes them to spec.runtime, launching every run without
// its credentials. A test that walks a decode struct against the generated
// CRD (controllers/core-controller/config/crd/bases) fails on such a field
// instead.
package crdcontract

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// Version is the CRD version the engine reads.
const Version = "v1alpha2"

// Schema is the openAPIV3Schema of one CRD version.
type Schema map[string]any

// Load reads the generated CRD for plural (e.g. "agentrevisions") and returns
// the openAPIV3Schema of Version.
func Load(t testing.TB, plural string) Schema {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("crdcontract: cannot locate this source file")
	}
	// internal/crdcontract -> orchestrator/
	path := filepath.Join(filepath.Dir(file), "..", "..", "..", "..",
		"controllers", "core-controller", "config", "crd", "bases", "core.aktis.ai_"+plural+".yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("crdcontract: %v", err)
	}
	var crd struct {
		Spec struct {
			Versions []struct {
				Name   string `json:"name"`
				Schema struct {
					OpenAPIV3Schema map[string]any `json:"openAPIV3Schema"`
				} `json:"schema"`
			} `json:"versions"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("crdcontract: %s: %v", path, err)
	}
	for _, v := range crd.Spec.Versions {
		if v.Name == Version {
			return Schema(v.Schema.OpenAPIV3Schema)
		}
	}
	t.Fatalf("crdcontract: %s serves no %s", path, Version)
	return nil
}

// At returns the sub-schema at a dotted property path ("spec", "status.conditions").
func (s Schema) At(t testing.TB, path string) Schema {
	t.Helper()
	cur := map[string]any(s)
	for _, name := range strings.Split(path, ".") {
		props, _ := cur["properties"].(map[string]any)
		next, ok := props[name].(map[string]any)
		if !ok {
			t.Fatalf("crdcontract: the schema has no %q", path)
		}
		cur = next
	}
	return Schema(cur)
}

// Missing lists the JSON paths that a value of the struct type of v would
// decode but that the schema does not define. An object the schema leaves
// open (x-kubernetes-preserve-unknown-fields with no properties, or no
// properties at all) accepts anything below it, as does a json.RawMessage
// or interface field. The top-level metadata is ObjectMeta and is skipped.
func (s Schema) Missing(v any) []string {
	var out []string
	walk(map[string]any(s), reflect.TypeOf(v), "", &out)
	sort.Strings(out)
	return out
}

// Check fails t with every path Missing reports.
func (s Schema) Check(t testing.TB, what string, v any) {
	t.Helper()
	if missing := s.Missing(v); len(missing) > 0 {
		t.Errorf("%s decodes fields the %s CRD does not have (the engine would always read them empty):\n  %s",
			what, Version, strings.Join(missing, "\n  "))
	}
}

var rawMessage = reflect.TypeOf(json.RawMessage(nil))

func walk(schema map[string]any, t reflect.Type, path string, out *[]string) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == rawMessage || t.Kind() == reflect.Interface {
		return
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return
		}
		if items, ok := schema["items"].(map[string]any); ok {
			walk(items, t.Elem(), path+"[]", out)
		}
	case reflect.Map:
		if ap, ok := schema["additionalProperties"].(map[string]any); ok {
			walk(ap, t.Elem(), path+".*", out)
		}
	case reflect.Struct:
		props, _ := schema["properties"].(map[string]any)
		if len(props) == 0 {
			return // an open object: anything below it is allowed
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() && !f.Anonymous {
				continue
			}
			name, inline := jsonName(f)
			if name == "-" {
				continue
			}
			if inline {
				walk(schema, f.Type, path, out)
				continue
			}
			child := join(path, name)
			if child == "metadata" {
				continue
			}
			sub, ok := props[name].(map[string]any)
			if !ok {
				*out = append(*out, child)
				continue
			}
			walk(sub, f.Type, child, out)
		}
	}
}

// jsonName is a field's JSON name, and whether encoding/json inlines it (an
// untagged embedded struct, or the ",inline" tag the API types use).
func jsonName(f reflect.StructField) (string, bool) {
	tag := f.Tag.Get("json")
	name, opts, _ := strings.Cut(tag, ",")
	if name == "" && (f.Anonymous || strings.Contains(opts, "inline")) {
		return "", true
	}
	if name == "" {
		return f.Name, false
	}
	return name, false
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return fmt.Sprintf("%s.%s", path, name)
}
