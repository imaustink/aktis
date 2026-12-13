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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

const (
	toolConditionReady  = aktisv1alpha2.ConditionReady
	toolRecheckInterval = 30 * time.Second
)

// ToolReconciler reconciles a Tool object.
type ToolReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=tools,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=tools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=tools/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=identityproviders,verbs=get;list;watch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agents,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch

// Reconcile reports a Tool Ready when it can run: a job Tool's workload
// checks out (see checkWorkload), a kind agent Tool's Agent exists and is
// not reporting Ready=False, and an agent-identity Tool's providers have
// credentials to act with. A local Tool's packaging is checked by CEL
// at admission. Nothing here creates anything.
func (r *ToolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var tool aktisv1alpha2.Tool
	if err := r.Get(ctx, req.NamespacedName, &tool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	condition := metav1.Condition{Type: toolConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "tool can run"}
	var warnings []string
	if tool.Spec.Kind == aktisv1alpha2.ToolExecutionJob && tool.Spec.Job != nil {
		var err error
		condition, warnings, err = checkWorkload(ctx, r.Client, tool.Namespace, tool.Spec.Job)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	if tool.Spec.Kind == aktisv1alpha2.ToolExecutionAgent && tool.Spec.AgentRef != nil {
		var agent aktisv1alpha2.Agent
		if err := r.Get(ctx, types.NamespacedName{Namespace: tool.Namespace, Name: tool.Spec.AgentRef.Name}, &agent); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			condition = metav1.Condition{Type: toolConditionReady, Status: metav1.ConditionFalse, Reason: "AgentNotFound",
				Message: fmt.Sprintf("Agent %q not found in namespace %q", tool.Spec.AgentRef.Name, tool.Namespace)}
		} else if bad, msg := isFalse(agent.Status.Conditions, aktisv1alpha2.ConditionReady); bad {
			condition = metav1.Condition{Type: toolConditionReady, Status: metav1.ConditionFalse, Reason: "AgentNotReady",
				Message: truncateMessage(fmt.Sprintf("Agent %q is not Ready: %s", agent.Name, msg))}
		}
	}
	if condition.Status == metav1.ConditionTrue && tool.Spec.Identity != nil && tool.Spec.Identity.DefaultIdentity == aktisv1alpha2.ToolIdentityModeAgent {
		if c, bad := checkAgentIdentity(ctx, r.Client, tool.Namespace, tool.Spec.Identity.IdentityProviders); bad {
			condition = c
		}
	}
	condition.ObservedGeneration = tool.Generation

	meta.SetStatusCondition(&tool.Status.Conditions, condition)
	tool.Status.ObservedGeneration = tool.Generation
	tool.Status.Warnings = warnings
	if err := r.Status().Update(ctx, &tool); err != nil {
		return ctrl.Result{}, err
	}
	if condition.Status != metav1.ConditionTrue {
		return ctrl.Result{RequeueAfter: toolRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

// checkWorkload validates a Workload for a run in namespace ns: its
// ServiceAccount exists and its resource quantities parse. An image not
// pinned by digest is a warning, not a failure.
func checkWorkload(ctx context.Context, c client.Client, ns string, w *aktisv1alpha2.Workload) (metav1.Condition, []string, error) {
	cond := metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: fmt.Sprintf("serviceAccount %q found", w.ServiceAccountName)}
	var warnings []string
	if !strings.Contains(w.Image, "@sha256:") {
		warnings = append(warnings, fmt.Sprintf("image %q is not pinned by digest", w.Image))
	}
	if _, err := toCoreResourceRequirements(w.Resources); err != nil {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "InvalidResources", err.Error()
		return cond, warnings, nil
	}
	var sa corev1.ServiceAccount
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: w.ServiceAccountName}, &sa); err != nil {
		if !apierrors.IsNotFound(err) {
			return cond, warnings, err
		}
		cond.Status, cond.Reason = metav1.ConditionFalse, "ServiceAccountMissing"
		cond.Message = fmt.Sprintf("serviceAccount %q not found in namespace %q; runs will fail to launch", w.ServiceAccountName, ns)
	}
	return cond, warnings, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ToolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.Tool{}).
		Watches(&aktisv1alpha2.Agent{}, handler.EnqueueRequestsFromMapFunc(r.toolsForAgent)).
		Named("tool").
		Complete(r)
}

// checkAgentIdentity confirms every resource provider a defaultIdentity:
// agent tool declares has an agentCredential to act with (docs/adr/0049 step
// 5). A runtime provider (any flow other than oauth: the model credential) is
// always the caller's, so it needs none. bad=false means nothing is wrong.
func checkAgentIdentity(ctx context.Context, c client.Client, namespace string, providers []string) (metav1.Condition, bool) {
	cond := metav1.Condition{Type: toolConditionReady, Status: metav1.ConditionFalse}
	for _, name := range providers {
		var idp aktisv1alpha2.IdentityProvider
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &idp); err != nil {
			if apierrors.IsNotFound(err) {
				cond.Reason = reasonIdentityProviderMissing
				cond.Message = fmt.Sprintf("defaultIdentity is agent, and IdentityProvider %q does not exist", name)
				return cond, true
			}
			cond.Status = metav1.ConditionUnknown
			cond.Reason = "IdentityProviderLookupFailed"
			cond.Message = err.Error()
			return cond, true
		}
		if idp.Spec.Flow != "" && idp.Spec.Flow != aktisv1alpha2.IdentityProviderFlowOAuth {
			continue
		}
		if idp.Spec.AgentCredential == nil {
			cond.Reason = "AgentCredentialMissing"
			cond.Message = fmt.Sprintf("defaultIdentity is agent, and IdentityProvider %q has no agentCredential for it to act with", name)
			return cond, true
		}
		if ready := meta.FindStatusCondition(idp.Status.Conditions, identityProviderConditionReady); ready != nil && ready.Status == metav1.ConditionFalse {
			cond.Reason = "AgentCredentialInvalid"
			cond.Message = fmt.Sprintf("IdentityProvider %q is not Ready: %s", name, ready.Message)
			return cond, true
		}
	}
	return metav1.Condition{}, false
}

// checkIdentityProviders reports the first of names with no IdentityProvider
// in ns ("" when all exist).
func checkIdentityProviders(ctx context.Context, c client.Client, ns string, names []string) (string, error) {
	for _, name := range names {
		var idp aktisv1alpha2.IdentityProvider
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &idp); err != nil {
			if apierrors.IsNotFound(err) {
				return name, nil
			}
			return "", err
		}
	}
	return "", nil
}

// toolsForAgent maps an Agent to the kind agent Tools in its namespace that
// call it, so a Tool's Ready follows its Agent.
func (r *ToolReconciler) toolsForAgent(ctx context.Context, o client.Object) []reconcile.Request {
	var tools aktisv1alpha2.ToolList
	if err := r.List(ctx, &tools, client.InNamespace(o.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "list tools for agent", "agent", o.GetName())
		return nil
	}
	var reqs []reconcile.Request
	for _, t := range tools.Items {
		if t.Spec.Kind == aktisv1alpha2.ToolExecutionAgent && t.Spec.AgentRef != nil && t.Spec.AgentRef.Name == o.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: t.Namespace, Name: t.Name}})
		}
	}
	return reqs
}
