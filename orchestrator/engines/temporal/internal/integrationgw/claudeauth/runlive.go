package claudeauth

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// PendingRunLiveFor bounds how long an AgentRun that has not started (phase
// Pending, or no phase yet) counts as live, from its creation. A Running run
// is bounded by its Job's activeDeadlineSeconds, which the controller always
// sets; a Job that never starts (never scheduled, rejected by a quota, no
// status ever written) has no such bound, and without this one would keep its
// expired grant resolving, and out of the sweep, forever. It outlasts a
// grant's own window (30 minutes) so a run slow to schedule still finds its
// grant when it starts; a pod that has not started uses no login meanwhile.
const PendingRunLiveFor = time.Hour

// AgentRunLiveness is K8sStoreOptions.RunLive over the AgentRuns in
// namespace: a run is live while it exists with the owner's uid (not a later
// run of the same name) and is Running, or has not started yet and was
// created less than PendingRunLiveFor before now. Succeeded and Failed are
// never live. Only an owner in group counts.
func AgentRunLiveness(client dynamic.Interface, namespace, group string, now func() time.Time) func(context.Context, metav1.OwnerReference) (bool, error) {
	if now == nil {
		now = time.Now
	}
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
		switch phase {
		case "Running":
			return true, nil
		case "", "Pending":
			created := run.GetCreationTimestamp().Time
			return !created.IsZero() && now().Sub(created) < PendingRunLiveFor, nil
		default: // Succeeded, Failed, or a phase this gateway does not know
			return false, nil
		}
	}
}
