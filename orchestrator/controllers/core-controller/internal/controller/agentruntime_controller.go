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
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// AgentRuntimeReconciler reports whether an AgentRuntime can run agents, so
// a broken runtime shows on the runtime, not only on each Agent
// (docs/adr/0065 §2).
type AgentRuntimeReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruntimes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruntimes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruntimes/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=egresspolicies;identityproviders,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch

// Reconcile sets Ready: the workload's ServiceAccount exists and its
// resources parse, and its IdentityProviders and EgressPolicies exist. The
// builtin runtime has no workload and is Ready unless a reference is
// missing. An image not pinned by digest is a warning.
func (r *AgentRuntimeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rt aktisv1alpha2.AgentRuntime
	if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	cond := metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "runtime can run agents"}
	var warnings []string
	rt.Status.Image = ""
	if w := rt.Spec.Workload; w != nil {
		var err error
		cond, warnings, err = checkWorkload(ctx, r.Client, rt.Namespace, w)
		if err != nil {
			return ctrl.Result{}, err
		}
		rt.Status.Image = w.Image
	}
	if cond.Status == metav1.ConditionTrue {
		missing, err := checkIdentityProviders(ctx, r.Client, rt.Namespace, rt.Spec.IdentityProviders)
		if err != nil {
			return ctrl.Result{}, err
		}
		if missing != "" {
			cond = metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: reasonIdentityProviderMissing, Message: fmt.Sprintf("IdentityProvider %q not found", missing)}
		}
	}
	if cond.Status == metav1.ConditionTrue {
		for _, ref := range rt.Spec.EgressPolicyRefs {
			var ep aktisv1alpha2.EgressPolicy
			if err := r.Get(ctx, types.NamespacedName{Namespace: rt.Namespace, Name: ref.Name}, &ep); err != nil {
				if !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
				cond = metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: "EgressPolicyMissing", Message: fmt.Sprintf("EgressPolicy %q not found", ref.Name)}
				break
			}
		}
	}
	cond.ObservedGeneration = rt.Generation
	meta.SetStatusCondition(&rt.Status.Conditions, cond)
	rt.Status.ObservedGeneration = rt.Generation
	rt.Status.Warnings = warnings
	if err := r.Status().Update(ctx, &rt); err != nil {
		return ctrl.Result{}, err
	}
	if cond.Status != metav1.ConditionTrue {
		return ctrl.Result{RequeueAfter: toolRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *AgentRuntimeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.AgentRuntime{}).
		Named("agentruntime").
		Complete(r)
}

// ModelConfigReconciler reports whether a ModelConfig's credential source
// exists.
type ModelConfigReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=modelconfigs,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=modelconfigs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=modelconfigs/finalizers,verbs=update

// Reconcile sets Ready: a credential.identityProvider exists. A
// credential.secretKeyRef is not read (the core-controller has no Secret
// list/watch); the egress proxy reports a missing one when it is used.
func (r *ModelConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var mc aktisv1alpha2.ModelConfig
	if err := r.Get(ctx, req.NamespacedName, &mc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cond := metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "model config is usable"}
	if c := mc.Spec.Credential; c != nil && c.IdentityProvider != "" {
		missing, err := checkIdentityProviders(ctx, r.Client, mc.Namespace, []string{c.IdentityProvider})
		if err != nil {
			return ctrl.Result{}, err
		}
		if missing != "" {
			cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, reasonIdentityProviderMissing, fmt.Sprintf("IdentityProvider %q not found", missing)
		}
	}
	cond.ObservedGeneration = mc.Generation
	meta.SetStatusCondition(&mc.Status.Conditions, cond)
	mc.Status.ObservedGeneration = mc.Generation
	if err := r.Status().Update(ctx, &mc); err != nil {
		return ctrl.Result{}, err
	}
	if cond.Status != metav1.ConditionTrue {
		return ctrl.Result{RequeueAfter: toolRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ModelConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.ModelConfig{}).
		Named("modelconfig").
		Complete(r)
}

// MCPServerReconciler sets an MCPServer's Accepted condition (spec
// validity). Discovery, status.discoveredTools and Ready/Degraded belong to
// the mcp-broker; this never touches them.
type MCPServerReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=mcpservers,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=mcpservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=mcpservers/finalizers,verbs=update

// Reconcile sets Accepted: the invocation IdentityProviders exist and, for
// agent identity, have credentials to act with.
func (r *MCPServerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s aktisv1alpha2.MCPServer
	if err := r.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cond := metav1.Condition{Type: aktisv1alpha2.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted", Message: "spec accepted"}
	if id := s.Spec.Identity; id != nil {
		missing, err := checkIdentityProviders(ctx, r.Client, s.Namespace, id.IdentityProviders)
		if err != nil {
			return ctrl.Result{}, err
		}
		if missing != "" {
			cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, reasonIdentityProviderMissing, fmt.Sprintf("IdentityProvider %q not found", missing)
		} else if id.DefaultIdentity == aktisv1alpha2.ToolIdentityModeAgent {
			if c, bad := checkAgentIdentity(ctx, r.Client, s.Namespace, id.IdentityProviders); bad {
				cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, c.Reason, c.Message
			}
		}
	}
	cond.ObservedGeneration = s.Generation
	prev := meta.FindStatusCondition(s.Status.Conditions, cond.Type)
	if prev == nil || prev.Status != cond.Status || prev.Reason != cond.Reason || prev.Message != cond.Message || prev.ObservedGeneration != cond.ObservedGeneration {
		meta.SetStatusCondition(&s.Status.Conditions, cond)
		if err := r.Status().Update(ctx, &s); err != nil {
			return ctrl.Result{}, err
		}
	}
	if cond.Status != metav1.ConditionTrue {
		return ctrl.Result{RequeueAfter: toolRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *MCPServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.MCPServer{}).
		Named("mcpserver").
		Complete(r)
}

// reasonIdentityProviderMissing marks an object naming an IdentityProvider
// that doesn't exist.
const reasonIdentityProviderMissing = "IdentityProviderMissing"
