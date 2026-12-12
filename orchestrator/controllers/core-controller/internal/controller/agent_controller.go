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
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// DefaultRevisionHistory is how many AgentRevisions an Agent keeps besides
// the serving one and any a live AgentRun uses.
const DefaultRevisionHistory = 10

// agentRecheckInterval re-runs a compile that failed, for references whose
// changes no watch delivers.
const agentRecheckInterval = time.Minute

// AgentReconciler compiles each Agent generation into an AgentRevision and
// reports Accepted, ResolvedRefs, Compatible and Ready (docs/adr/0065 §2).
type AgentReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// ConfigMapReader reads ConfigMaps (system prompts, skill markdown and
	// bundles) uncached, so the manager holds no cluster-wide ConfigMap
	// cache. Defaults to mgr.GetAPIReader().
	ConfigMapReader client.Reader
	// RevisionHistory overrides DefaultRevisionHistory when > 0.
	RevisionHistory int
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=agents,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agents/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agenttemplates;agentruntimes;modelconfigs;tools;mcpservers;skills;egresspolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruns,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create

// Reconcile compiles the Agent. A good compile creates (or reuses) the
// AgentRevision named by its hash, materialises its skills ConfigMap, marks
// it Ready and serves it. A bad one changes nothing that serves: the last
// good revision keeps serving and the conditions say why.
func (r *AgentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var agent aktisv1alpha2.Agent
	if err := r.Get(ctx, req.NamespacedName, &agent); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !agent.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	spec, files, report, err := compileAgent(ctx, r.Client, r.cmReader(), &agent)
	if err != nil {
		return ctrl.Result{}, err
	}

	gen := agent.Generation
	status := agent.Status.DeepCopy()
	status.ObservedGeneration = gen
	status.Warnings = report.warnings
	meta.SetStatusCondition(&status.Conditions, condition(aktisv1alpha2.ConditionAccepted, report.notAccepted, "Accepted", "spec accepted", gen))
	meta.SetStatusCondition(&status.Conditions, condition(aktisv1alpha2.ConditionResolvedRefs, report.unresolved, "ResolvedRefs", "every reference resolved", gen))
	meta.SetStatusCondition(&status.Conditions, condition(aktisv1alpha2.ConditionCompatible, report.incompatible, "Compatible", "the runtime can honour every binding", gen))

	var result ctrl.Result
	if report.ok() {
		rev, err := r.ensureRevision(ctx, &agent, spec, files)
		if err != nil {
			return ctrl.Result{}, err
		}
		status.LatestRevision = rev.Name
		if meta.IsStatusConditionTrue(rev.Status.Conditions, aktisv1alpha2.ConditionReady) {
			status.ServingRevision = rev.Name
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Serving",
				Message: fmt.Sprintf("serving AgentRevision %q", rev.Name), ObservedGeneration: gen,
			})
		} else {
			msg := fmt.Sprintf("AgentRevision %q is not Ready", rev.Name)
			if c := meta.FindStatusCondition(rev.Status.Conditions, aktisv1alpha2.ConditionReady); c != nil {
				msg += ": " + c.Message
			}
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: "RevisionNotReady",
				Message: truncateMessage(msg), ObservedGeneration: gen,
			})
			result.RequeueAfter = agentRecheckInterval
		}
	} else {
		reason, msg := "NotCompiled", "the current generation did not compile"
		for _, typ := range []string{aktisv1alpha2.ConditionAccepted, aktisv1alpha2.ConditionResolvedRefs, aktisv1alpha2.ConditionCompatible} {
			if c := meta.FindStatusCondition(status.Conditions, typ); c != nil && c.Status == metav1.ConditionFalse {
				reason, msg = c.Reason, c.Message
				break
			}
		}
		if status.ServingRevision != "" {
			msg = fmt.Sprintf("still serving AgentRevision %q: %s", status.ServingRevision, msg)
		}
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: reason,
			Message: truncateMessage(msg), ObservedGeneration: gen,
		})
		log.Info("agent did not compile", "agent", agent.Name, "reason", reason)
		result.RequeueAfter = agentRecheckInterval
	}

	if !equality.Semantic.DeepEqual(&agent.Status, status) {
		agent.Status = *status
		if err := r.Status().Update(ctx, &agent); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.collectRevisions(ctx, &agent); err != nil {
		return ctrl.Result{}, err
	}
	return result, nil
}

func (r *AgentReconciler) cmReader() client.Reader {
	if r.ConfigMapReader != nil {
		return r.ConfigMapReader
	}
	return r.Client
}

// ensureRevision returns the AgentRevision for spec, creating it and its
// skills ConfigMap, and marking it Ready, as needed.
func (r *AgentReconciler) ensureRevision(ctx context.Context, agent *aktisv1alpha2.Agent, spec *aktisv1alpha2.AgentRevisionSpec, files map[string]string) (*aktisv1alpha2.AgentRevision, error) {
	name, err := revisionName(agent.Name, spec)
	if err != nil {
		return nil, err
	}
	var rev aktisv1alpha2.AgentRevision
	key := types.NamespacedName{Namespace: agent.Namespace, Name: name}
	if err := r.Get(ctx, key, &rev); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		rev = aktisv1alpha2.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: agent.Namespace,
				Labels:    map[string]string{aktisv1alpha2.AgentRevisionAgentUIDLabel: string(agent.UID)},
			},
			Spec: *spec,
		}
		if err := controllerutil.SetControllerReference(agent, &rev, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, &rev); err != nil {
			return nil, err
		}
		logf.FromContext(ctx).Info("compiled agent revision", "agent", agent.Name, "revision", name)
	}
	if meta.IsStatusConditionTrue(rev.Status.Conditions, aktisv1alpha2.ConditionReady) {
		return &rev, nil
	}

	if len(files) > 0 && rev.Spec.Runtime.Type != aktisv1alpha2.RuntimeTypeBuiltin {
		cmName := name + "-skills"
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: agent.Namespace,
				Labels:    map[string]string{aktisv1alpha2.AgentRevisionAgentUIDLabel: string(agent.UID)},
			},
			Data: files,
		}
		if err := controllerutil.SetControllerReference(&rev, cm, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, cm); err != nil && !apierrors.IsAlreadyExists(err) {
			if !apierrors.IsInvalid(err) && !apierrors.IsRequestEntityTooLargeError(err) {
				return nil, err
			}
			// Too big or otherwise refused: the revision can never become
			// Ready, so say so on it (and, through it, on the Agent).
			meta.SetStatusCondition(&rev.Status.Conditions, metav1.Condition{
				Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: reasonSkillsConfigMapFailed,
				Message: truncateMessage(err.Error()),
			})
			return &rev, r.Status().Update(ctx, &rev)
		}
		rev.Status.SkillsConfigMap = cmName
	}
	meta.SetStatusCondition(&rev.Status.Conditions, metav1.Condition{
		Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "revision is ready to run",
	})
	if err := r.Status().Update(ctx, &rev); err != nil {
		return nil, err
	}
	return &rev, nil
}

// reasonSkillsConfigMapFailed marks a revision whose skills ConfigMap the API
// server refused (too large or invalid). It is permanent: the revision's spec,
// and so its files, never change.
const reasonSkillsConfigMapFailed = "SkillsConfigMapFailed"

// collectRevisions deletes an Agent's revisions beyond the newest
// RevisionHistory, sparing the serving and latest ones and any revision a
// live (non-terminal) AgentRun names.
func (r *AgentReconciler) collectRevisions(ctx context.Context, agent *aktisv1alpha2.Agent) error {
	var revs aktisv1alpha2.AgentRevisionList
	if err := r.List(ctx, &revs, client.InNamespace(agent.Namespace), client.MatchingLabels{aktisv1alpha2.AgentRevisionAgentUIDLabel: string(agent.UID)}); err != nil {
		return err
	}
	keep := r.RevisionHistory
	if keep <= 0 {
		keep = DefaultRevisionHistory
	}
	if len(revs.Items) <= keep {
		return nil
	}
	// A namespace-wide list filtered here rather than a field-indexed one,
	// so this also works through an uncached client.
	var runs aktisv1alpha2.AgentRunList
	if err := r.List(ctx, &runs, client.InNamespace(agent.Namespace)); err != nil {
		return err
	}
	inUse := map[string]bool{agent.Status.ServingRevision: true, agent.Status.LatestRevision: true}
	for _, run := range runs.Items {
		if run.Status.Phase != aktisv1alpha2.AgentRunPhaseSucceeded && run.Status.Phase != aktisv1alpha2.AgentRunPhaseFailed {
			inUse[run.Spec.RevisionRef] = true
		}
	}
	items := revs.Items
	sort.SliceStable(items, func(i, j int) bool {
		ti, tj := items[i].CreationTimestamp, items[j].CreationTimestamp
		if !ti.Equal(&tj) {
			return tj.Before(&ti)
		}
		return items[i].Spec.Agent.Generation > items[j].Spec.Agent.Generation
	})
	for i := range items {
		if i < keep || inUse[items[i].Name] {
			continue
		}
		if err := r.Delete(ctx, &items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		logf.FromContext(ctx).Info("deleted old agent revision", "agent", agent.Name, "revision", items[i].Name)
	}
	return nil
}

// Field indexes from referrers to what they reference, so a change to any
// referenced object recompiles the Agents that use it, directly or through a
// template or skill. Keys are "<Kind>/<namespace>/<name>".
const (
	agentRefsIndex    = "aktis.agent.refs"
	templateRefsIndex = "aktis.agenttemplate.refs"
	skillRefsIndex    = "aktis.skill.refs"
)

func refKey(kind, ns, name string) string { return kind + "/" + ns + "/" + name }

func bindingKeys(bs []aktisv1alpha2.ToolBinding, ns string) []string {
	var keys []string
	for _, b := range bs {
		keys = append(keys, refKey(string(b.ToolRef.Kind), refNamespace(b.ToolRef.Namespace, ns), b.ToolRef.Name))
	}
	return keys
}

func templateKeys(t *aktisv1alpha2.AgentTemplateSpec, ns string) []string {
	keys := bindingKeys(t.Tools, ns)
	if t.ModelConfigRef != nil {
		keys = append(keys, refKey("ModelConfig", refNamespace(t.ModelConfigRef.Namespace, ns), t.ModelConfigRef.Name))
	}
	if t.SystemPromptFrom != nil {
		keys = append(keys, refKey("ConfigMap", ns, t.SystemPromptFrom.ConfigMapKeyRef.Name))
	}
	for _, s := range t.Skills {
		keys = append(keys, refKey("Skill", refNamespace(s.SkillRef.Namespace, ns), s.SkillRef.Name))
	}
	for _, a := range t.SubAgents {
		keys = append(keys, refKey("Agent", ns, a.AgentRef.Name))
	}
	return keys
}

func agentKeys(o client.Object) []string {
	a := o.(*aktisv1alpha2.Agent)
	keys := []string{refKey("AgentRuntime", a.Namespace, a.Spec.RuntimeRef.Name)}
	if a.Spec.Template.Ref != nil {
		keys = append(keys, refKey("AgentTemplate", a.Namespace, a.Spec.Template.Ref.Name))
	}
	if a.Spec.Template.Inline != nil {
		keys = append(keys, templateKeys(a.Spec.Template.Inline, a.Namespace)...)
	}
	for _, e := range a.Spec.EgressPolicyRefs {
		keys = append(keys, refKey("EgressPolicy", a.Namespace, e.Name))
	}
	return keys
}

func skillKeys(o client.Object) []string {
	s := o.(*aktisv1alpha2.Skill)
	keys := bindingKeys(s.Spec.Tools, s.Namespace)
	for _, a := range s.Spec.SubAgents {
		keys = append(keys, refKey("Agent", s.Namespace, a.AgentRef.Name))
	}
	if s.Spec.MarkdownFrom != nil {
		keys = append(keys, refKey("ConfigMap", s.Namespace, s.Spec.MarkdownFrom.ConfigMapKeyRef.Name))
	}
	if s.Spec.Source != nil && s.Spec.Source.ConfigMap != nil {
		keys = append(keys, refKey("ConfigMap", s.Namespace, s.Spec.Source.ConfigMap.Name))
	}
	return keys
}

// agentsFor maps a changed object of the given kind to the Agents that use
// it: directly, through an AgentTemplate, or through a Skill (bound directly
// or by a template); an EgressPolicy also through the AgentRuntimes that
// name it.
func (r *AgentReconciler) agentsFor(kind string) handler.MapFunc {
	return func(ctx context.Context, o client.Object) []reconcile.Request {
		seen := map[types.NamespacedName]bool{}
		var reqs []reconcile.Request
		addAgents := func(key string) {
			var agents aktisv1alpha2.AgentList
			if err := r.List(ctx, &agents, client.MatchingFields{agentRefsIndex: key}); err != nil {
				logf.FromContext(ctx).Error(err, "listing agents by reference", "key", key)
				return
			}
			for _, a := range agents.Items {
				n := client.ObjectKeyFromObject(&a)
				if !seen[n] {
					seen[n] = true
					reqs = append(reqs, reconcile.Request{NamespacedName: n})
				}
			}
		}
		viaTemplates := func(key string) {
			var tpls aktisv1alpha2.AgentTemplateList
			if err := r.List(ctx, &tpls, client.MatchingFields{templateRefsIndex: key}); err != nil {
				logf.FromContext(ctx).Error(err, "listing agent templates by reference", "key", key)
				return
			}
			for _, t := range tpls.Items {
				addAgents(refKey("AgentTemplate", t.Namespace, t.Name))
			}
		}
		key := refKey(kind, o.GetNamespace(), o.GetName())
		addAgents(key)
		viaTemplates(key)
		var skills aktisv1alpha2.SkillList
		if err := r.List(ctx, &skills, client.MatchingFields{skillRefsIndex: key}); err == nil {
			for _, s := range skills.Items {
				sk := refKey("Skill", s.Namespace, s.Name)
				addAgents(sk)
				viaTemplates(sk)
			}
		}
		if kind == "EgressPolicy" {
			var rts aktisv1alpha2.AgentRuntimeList
			if err := r.List(ctx, &rts, client.InNamespace(o.GetNamespace())); err == nil {
				for _, rt := range rts.Items {
					for _, e := range rt.Spec.EgressPolicyRefs {
						if e.Name == o.GetName() {
							addAgents(refKey("AgentRuntime", rt.Namespace, rt.Name))
						}
					}
				}
			}
		}
		return reqs
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *AgentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ctx := context.Background()
	idx := mgr.GetFieldIndexer()
	if err := idx.IndexField(ctx, &aktisv1alpha2.Agent{}, agentRefsIndex, agentKeys); err != nil {
		return err
	}
	if err := idx.IndexField(ctx, &aktisv1alpha2.AgentTemplate{}, templateRefsIndex, func(o client.Object) []string {
		t := o.(*aktisv1alpha2.AgentTemplate)
		return templateKeys(&t.Spec, t.Namespace)
	}); err != nil {
		return err
	}
	if err := idx.IndexField(ctx, &aktisv1alpha2.Skill{}, skillRefsIndex, skillKeys); err != nil {
		return err
	}
	if r.ConfigMapReader == nil {
		r.ConfigMapReader = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.Agent{}).
		Owns(&aktisv1alpha2.AgentRevision{}).
		Watches(&aktisv1alpha2.Agent{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("Agent"))).
		Watches(&aktisv1alpha2.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("AgentRuntime"))).
		Watches(&aktisv1alpha2.AgentTemplate{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("AgentTemplate"))).
		Watches(&aktisv1alpha2.ModelConfig{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("ModelConfig"))).
		Watches(&aktisv1alpha2.Tool{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("Tool"))).
		Watches(&aktisv1alpha2.MCPServer{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("MCPServer"))).
		Watches(&aktisv1alpha2.Skill{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("Skill"))).
		Watches(&aktisv1alpha2.EgressPolicy{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("EgressPolicy"))).
		// Metadata only: a change to a referenced ConfigMap recompiles,
		// without caching every ConfigMap's data in the manager.
		WatchesMetadata(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.agentsFor("ConfigMap"))).
		Named("agent").
		Complete(r)
}
