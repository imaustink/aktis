package migrate

import (
	"context"
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

func crd(plural, group string, stored ...string) *unstructured.Unstructured {
	s := make([]any, len(stored))
	for i, v := range stored {
		s[i] = v
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": plural + "." + group},
		"spec": map[string]any{
			"group": group,
			"names": map[string]any{"plural": plural},
			"versions": []any{
				map[string]any{"name": "v1alpha1", "served": false, "storage": false},
				map[string]any{"name": "v1alpha2", "served": true, "storage": true},
			},
		},
		"status": map[string]any{"storedVersions": s},
	}}
}

func cr(kind, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(Group + "/v1alpha2")
	u.SetKind(kind)
	u.SetNamespace("ns")
	u.SetName(name)
	return u
}

func TestMigrateStorage(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		crdGVR: "CustomResourceDefinitionList",
		{Group: Group, Version: "v1alpha2", Resource: "agents"}:      "AgentList",
		{Group: Group, Version: "v1alpha2", Resource: "connections"}: "ConnectionList",
		{Group: Group, Version: "v1alpha2", Resource: "skills"}:      "SkillList",
	}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds,
		crd("agents", Group, "v1alpha1", "v1alpha2"),
		crd("connections", Group, "v1alpha1", "v1alpha2"),
		crd("skills", Group, "v1alpha2"),
		crd("widgets", "example.com", "v1alpha1", "v1alpha2"),
		cr("Agent", "good"), cr("Agent", "bad"),
		cr("Connection", "c1"), cr("Connection", "c2"),
		cr("Skill", "s1"),
	)
	var updated []string
	dyn.PrependReactor("update", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		u := a.(k8stesting.UpdateAction)
		if u.GetSubresource() != "" {
			return false, nil, nil
		}
		obj := u.GetObject().(*unstructured.Unstructured)
		updated = append(updated, a.GetResource().Resource+"/"+obj.GetName())
		if obj.GetName() == "bad" {
			return true, nil, apierrors.NewInvalid(schema.GroupKind{Group: Group, Kind: "Agent"}, "bad", nil)
		}
		return false, nil, nil
	})

	res, err := MigrateStorage(ctx, dyn, nolog)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rewritten != 3 {
		t.Errorf("rewritten = %d, want 3 (good, c1, c2); updates: %v", res.Rewritten, updated)
	}
	if len(res.Stuck) != 1 || res.Stuck[0] != "agents ns/bad" {
		t.Errorf("stuck = %v", res.Stuck)
	}
	if len(res.Trimmed) != 1 || res.Trimmed[0] != "connections."+Group {
		t.Errorf("trimmed = %v, want only connections", res.Trimmed)
	}
	for _, u := range updated {
		if u == "skills/s1" {
			t.Error("rewrote an object of a CRD already at its storage version")
		}
	}

	get := func(name string) *unstructured.Unstructured {
		u, err := dyn.Resource(crdGVR).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	if !storedOnly(get("connections."+Group), "v1alpha2") {
		t.Error("connections storedVersions not trimmed")
	}
	if storedOnly(get("agents."+Group), "v1alpha2") {
		t.Error("agents storedVersions trimmed despite a stuck object")
	}
	if storedOnly(get("widgets.example.com"), "v1alpha2") {
		t.Error("touched another group's CRD")
	}

	// Idempotent: once the bad object is fixed, the next run finishes.
	dyn.ReactionChain = dyn.ReactionChain[1:]
	res, err = MigrateStorage(ctx, dyn, nolog)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Trimmed) != 1 || res.Trimmed[0] != "agents."+Group || len(res.Stuck) != 0 {
		t.Errorf("second run = %+v", res)
	}
}

// storedOnly reports whether a CRD already stores only version v.
func storedOnly(crd *unstructured.Unstructured, v string) bool {
	stored, _, _ := unstructured.NestedStringSlice(crd.Object, "status", "storedVersions")
	return slices.Equal(stored, []string{v})
}
