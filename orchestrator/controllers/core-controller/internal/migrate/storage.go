package migrate

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// Group is the API group whose stored objects MigrateStorage rewrites.
const Group = "core.aktis.ai"

var crdGVR = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}

// StorageResult counts what MigrateStorage did.
type StorageResult struct {
	// Rewritten objects, re-encoded at the storage version.
	Rewritten int
	// Stuck objects the API server refused to rewrite (typically a v1alpha1
	// object that does not validate as v1alpha2), by "<plural> <ns>/<name>".
	Stuck []string
	// Trimmed CRDs whose status.storedVersions is now only the storage version.
	Trimmed []string
}

// MigrateStorage moves every core.aktis.ai object off old storage versions
// (docs/crds.md "Migrating from v1alpha1"). For each core.aktis.ai CRD whose
// status.storedVersions lists a version other than its storage version, it
// rewrites every object unchanged (which the API server stores at the
// storage version), then sets storedVersions to just the storage version.
//
// An object the API server refuses (a v1alpha1 object read as v1alpha2 that
// misses fields v1alpha2 requires) is left as it is and reported, and that
// CRD's storedVersions is not trimmed: its old version stays listed, and the
// CRD keeps it as an unserved placeholder, until the object is fixed (say,
// re-applied in its v1alpha2 shape from git) or deleted. The step is
// idempotent, so the next sync finishes the job.
func MigrateStorage(ctx context.Context, dyn dynamic.Interface, logf Logf) (StorageResult, error) {
	var res StorageResult
	crds, err := dyn.Resource(crdGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return res, fmt.Errorf("list CRDs: %w", err)
	}
	for i := range crds.Items {
		crd := &crds.Items[i]
		group, _, _ := unstructured.NestedString(crd.Object, "spec", "group")
		if group != Group {
			continue
		}
		storage := storageVersion(crd)
		stored, _, _ := unstructured.NestedStringSlice(crd.Object, "status", "storedVersions")
		if storage == "" || (len(stored) == 1 && stored[0] == storage) || len(stored) == 0 {
			continue
		}
		plural, _, _ := unstructured.NestedString(crd.Object, "spec", "names", "plural")
		gvr := schema.GroupVersionResource{Group: Group, Version: storage, Resource: plural}

		stuck := 0
		cont := ""
		for {
			list, err := dyn.Resource(gvr).List(ctx, metav1.ListOptions{Limit: 200, Continue: cont})
			if err != nil {
				return res, fmt.Errorf("list %s: %w", plural, err)
			}
			for j := range list.Items {
				obj := &list.Items[j]
				_, err := dyn.Resource(gvr).Namespace(obj.GetNamespace()).Update(ctx, obj, metav1.UpdateOptions{})
				switch {
				case err == nil, apierrors.IsNotFound(err), apierrors.IsConflict(err):
					// A conflict means someone else wrote it, at the storage version.
					res.Rewritten++
				case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
					stuck++
					id := fmt.Sprintf("%s %s/%s", plural, obj.GetNamespace(), obj.GetName())
					res.Stuck = append(res.Stuck, id)
					logf("cannot rewrite %s at %s (fix or delete it, then re-sync): %v", id, storage, err)
				default:
					return res, fmt.Errorf("rewrite %s %s/%s: %w", plural, obj.GetNamespace(), obj.GetName(), err)
				}
			}
			if cont = list.GetContinue(); cont == "" {
				break
			}
		}
		if stuck > 0 {
			logf("%s: %d object(s) still stored at an old version; storedVersions left as %v", plural, stuck, stored)
			continue
		}

		// Re-read for a fresh resourceVersion, then trim.
		fresh, err := dyn.Resource(crdGVR).Get(ctx, crd.GetName(), metav1.GetOptions{})
		if err != nil {
			return res, fmt.Errorf("get CRD %s: %w", crd.GetName(), err)
		}
		if err := unstructured.SetNestedStringSlice(fresh.Object, []string{storage}, "status", "storedVersions"); err != nil {
			return res, err
		}
		if _, err := dyn.Resource(crdGVR).UpdateStatus(ctx, fresh, metav1.UpdateOptions{}); err != nil {
			return res, fmt.Errorf("trim storedVersions on %s: %w", crd.GetName(), err)
		}
		res.Trimmed = append(res.Trimmed, crd.GetName())
		logf("%s: storedVersions %v -> [%s]", crd.GetName(), stored, storage)
	}
	return res, nil
}

func storageVersion(crd *unstructured.Unstructured) string {
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	for _, v := range versions {
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		if s, _ := m["storage"].(bool); s {
			name, _ := m["name"].(string)
			return name
		}
	}
	return ""
}
