package claudeauth

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// AgentRunLiveness is K8sStoreOptions.RunLive over the AgentRuns in
// namespace: a run is live while it exists with the owner's uid (not a later
// run of the same name) and its phase is not Succeeded or Failed. Only an
// owner in group counts.
func AgentRunLiveness(client dynamic.Interface, namespace, group string) func(context.Context, metav1.OwnerReference) (bool, error) {
	return func(ctx context.Context, owner metav1.OwnerReference) (bool, error) {
		gv, err := schema.ParseGroupVersion(owner.APIVersion)
		if err != nil || gv.Group != group || owner.Kind != "AgentRun" {
			return false, nil
		}
		gvr := gv.WithResource("agentruns")
		run, err := client.Resource(gvr).Namespace(namespace).Get(ctx, owner.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if run.GetUID() != owner.UID {
			return false, nil
		}
		phase, _, _ := unstructured.NestedString(run.Object, "status", "phase")
		return phase != "Succeeded" && phase != "Failed", nil
	}
}
