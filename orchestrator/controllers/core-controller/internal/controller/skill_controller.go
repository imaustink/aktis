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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// SkillReconciler reconciles a Skill object.
type SkillReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// ConfigMapReader reads the markdown or bundle ConfigMap uncached.
	// Defaults to mgr.GetAPIReader().
	ConfigMapReader client.Reader
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=skills,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=skills/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=skills/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=tools;mcpservers;agents,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get

// Reconcile reports a Skill Ready when its content source exists and the
// tools and sub-agents it binds in its own namespace exist. Cross-namespace
// bindings are checked, with their permissions, on each Agent that uses the
// skill. A static sanity check, not an authorization boundary.
func (r *SkillReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var skill aktisv1alpha2.Skill
	if err := r.Get(ctx, req.NamespacedName, &skill); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var missing []string
	if err := r.checkContent(ctx, &skill, &missing); err != nil {
		return ctrl.Result{}, err
	}
	for _, b := range skill.Spec.Tools {
		if b.ToolRef.Namespace != "" && b.ToolRef.Namespace != skill.Namespace {
			continue
		}
		var obj client.Object = &aktisv1alpha2.Tool{}
		if b.ToolRef.Kind == aktisv1alpha2.ToolKindMCPServer {
			obj = &aktisv1alpha2.MCPServer{}
		}
		if err := r.Get(ctx, types.NamespacedName{Namespace: skill.Namespace, Name: b.ToolRef.Name}, obj); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			missing = append(missing, fmt.Sprintf("%s %q", b.ToolRef.Kind, b.ToolRef.Name))
		}
	}
	for _, sa := range skill.Spec.SubAgents {
		var a aktisv1alpha2.Agent
		if err := r.Get(ctx, types.NamespacedName{Namespace: skill.Namespace, Name: sa.AgentRef.Name}, &a); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			missing = append(missing, fmt.Sprintf("Agent %q", sa.AgentRef.Name))
		}
	}

	condition := metav1.Condition{
		Type:               aktisv1alpha2.ConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             "RefsResolved",
		Message:            "content and references resolved",
		ObservedGeneration: skill.Generation,
	}
	if len(missing) > 0 {
		condition.Status = metav1.ConditionFalse
		condition.Reason = "RefsMissing"
		condition.Message = "not found: " + strings.Join(missing, ", ")
		log.Info("skill references missing objects", "skill", skill.Name, "missing", missing)
	}

	meta.SetStatusCondition(&skill.Status.Conditions, condition)
	skill.Status.ObservedGeneration = skill.Generation
	if err := r.Status().Update(ctx, &skill); err != nil {
		return ctrl.Result{}, err
	}
	if condition.Status == metav1.ConditionFalse {
		return ctrl.Result{RequeueAfter: toolRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

func (r *SkillReconciler) checkContent(ctx context.Context, skill *aktisv1alpha2.Skill, missing *[]string) error {
	reader := r.ConfigMapReader
	if reader == nil {
		reader = r.Client
	}
	var name, key string
	switch {
	case skill.Spec.MarkdownFrom != nil:
		name, key = skill.Spec.MarkdownFrom.ConfigMapKeyRef.Name, skill.Spec.MarkdownFrom.ConfigMapKeyRef.Key
	case skill.Spec.Source != nil && skill.Spec.Source.ConfigMap != nil:
		name = skill.Spec.Source.ConfigMap.Name
	default:
		return nil
	}
	var cm corev1.ConfigMap
	if err := reader.Get(ctx, types.NamespacedName{Namespace: skill.Namespace, Name: name}, &cm); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		*missing = append(*missing, fmt.Sprintf("ConfigMap %q", name))
		return nil
	}
	if key != "" {
		if _, ok := cm.Data[key]; !ok {
			*missing = append(*missing, fmt.Sprintf("ConfigMap %q key %q", name, key))
		}
	}
	if src := skill.Spec.Source; src != nil && src.ConfigMap != nil {
		for _, f := range src.ConfigMap.Files {
			if _, ok := cm.Data[f.Key]; !ok {
				*missing = append(*missing, fmt.Sprintf("ConfigMap %q key %q", name, f.Key))
			}
		}
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *SkillReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.ConfigMapReader == nil {
		r.ConfigMapReader = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.Skill{}).
		Named("skill").
		Complete(r)
}
