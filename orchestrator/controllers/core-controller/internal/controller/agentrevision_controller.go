/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// AgentRevisionReconciler keeps an AgentRevision, and so the skills
// ConfigMap it owns, while a non-terminal AgentRun names it (docs/adr/0065
// §2). Every revision carries AgentRevisionInUseFinalizer. Once a revision
// is deleted, by retention or with its Agent, the finalizer comes off only
// when no running AgentRun uses it any more.
type AgentRevisionReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruns,verbs=get;list;watch

// Reconcile adds the finalizer to a live revision that lacks it, and removes
// it from a deleted one that no non-terminal AgentRun names.
func (r *AgentRevisionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rev aktisv1alpha2.AgentRevision
	if err := r.Get(ctx, req.NamespacedName, &rev); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if rev.DeletionTimestamp.IsZero() {
		if controllerutil.AddFinalizer(&rev, aktisv1alpha2.AgentRevisionInUseFinalizer) {
			return ctrl.Result{}, r.Update(ctx, &rev)
		}
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(&rev, aktisv1alpha2.AgentRevisionInUseFinalizer) {
		return ctrl.Result{}, nil
	}
	inUse, err := revisionInUse(ctx, r.Client, rev.Namespace, rev.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	if inUse {
		// The AgentRun watch brings us back when the run ends.
		return ctrl.Result{}, nil
	}
	controllerutil.RemoveFinalizer(&rev, aktisv1alpha2.AgentRevisionInUseFinalizer)
	if err := r.Update(ctx, &rev); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	logf.FromContext(ctx).Info("released deleted agent revision", "revision", rev.Name)
	return ctrl.Result{}, nil
}

// revisionInUse reports whether a non-terminal AgentRun in ns names the
// revision. A namespace-wide list filtered here rather than a field-indexed
// one, so this also works through an uncached client.
func revisionInUse(ctx context.Context, c client.Client, ns, name string) (bool, error) {
	var runs aktisv1alpha2.AgentRunList
	if err := c.List(ctx, &runs, client.InNamespace(ns)); err != nil {
		return false, err
	}
	for _, run := range runs.Items {
		if run.Spec.RevisionRef == name && !agentRunTerminal(&run) {
			return true, nil
		}
	}
	return false, nil
}

// agentRunTerminal reports whether a run has finished.
func agentRunTerminal(run *aktisv1alpha2.AgentRun) bool {
	return run.Status.Phase == aktisv1alpha2.AgentRunPhaseSucceeded || run.Status.Phase == aktisv1alpha2.AgentRunPhaseFailed
}

// SetupWithManager sets up the controller with the Manager.
func (r *AgentRevisionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.AgentRevision{}).
		Watches(&aktisv1alpha2.AgentRun{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			run, ok := o.(*aktisv1alpha2.AgentRun)
			if !ok || run.Spec.RevisionRef == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.RevisionRef}}}
		})).
		Named("agentrevision").
		Complete(r)
}
