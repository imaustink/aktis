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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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

// AgentRunReconciler reconciles a AgentRun object
type AgentRunReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Retention is how long a terminal AgentRun (and the Secret it owns) is
	// kept before reclamation. Zero means DefaultAgentRunRetention -- there is
	// deliberately no "keep forever" setting, since that is the behaviour that
	// let credential-bearing Secrets accumulate indefinitely.
	Retention time.Duration
	// PodReader reads a failed Job's pods to record why it failed (OOMKilled,
	// Evicted, ...) -- see failedRunMessage. Uncached (mgr.GetAPIReader()) on
	// purpose; nil falls back to the Job's own conditions.
	PodReader client.Reader
	// Egress turns on egress enforcement for agent pods (ADR 0065 §5): a
	// per-run NetworkPolicy, the egress proxy's env and CA, and placeholders
	// for the credentials the proxy injects. Zero value: off.
	Egress EgressConfig
}

// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentruns/finalizers,verbs=update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=agentrevisions,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs/status,verbs=get
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;create;update
// +kubebuilder:rbac:groups=core.aktis.ai,resources=egresspolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=core.aktis.ai,resources=identityproviders,verbs=get;list;watch

// Reconcile launches an agent invocation as the same hardened one-shot Job a
// ToolRun gets (shared buildRunJob), built from the AgentRevision the run
// names (docs/adr/0065 §2) and never from the live Agent, and mirrors the
// Job's status onto AgentRun.status. Results flow over the callback.
func (r *AgentRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var run aktisv1alpha2.AgentRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Already terminal — reclaim it once its retention window has elapsed.
	//
	// Nothing else ever deleted an AgentRun. The Job it creates carries a TTL
	// and disappears, but the CR and the per-run `<name>-identity` Secret it
	// owns persisted forever: a live cluster was found holding runs 8 days old,
	// each still carrying encrypted credential material in etcd long after the
	// run that needed it had finished. That is both unbounded object growth and
	// a credential-lifetime problem, so retention is bounded here rather than
	// left to an operator remembering to prune.
	//
	// Deleting the CR cascades to the Secret through its ownerReference, so
	// this single delete reclaims both.
	if run.Status.Phase == aktisv1alpha2.AgentRunPhaseSucceeded || run.Status.Phase == aktisv1alpha2.AgentRunPhaseFailed {
		retention := r.retention()
		// A run whose completion time was never recorded (older CRs predate the
		// field) falls back to its creation time -- reclaiming late is fine,
		// never reclaiming is not.
		finishedAt := run.Status.CompletionTime
		if finishedAt == nil {
			finishedAt = &run.CreationTimestamp
		}
		age := time.Since(finishedAt.Time)
		if age >= retention {
			log.Info("reclaiming terminal AgentRun", "name", run.Name, "phase", run.Status.Phase, "age", age.String())
			if err := r.Delete(ctx, &run); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
		// Come back exactly when it becomes eligible rather than polling.
		return ctrl.Result{RequeueAfter: retention - age}, nil
	}

	if run.Status.JobName == "" {
		return r.createJob(ctx, &run)
	}

	return r.syncJobStatus(ctx, &run)
}

// DefaultAgentRunRetention is how long a terminal AgentRun (and the Secret it
// owns) is kept before being reclaimed. Long enough to inspect a failure by
// hand, short enough that credential material does not linger.
const DefaultAgentRunRetention = 1 * time.Hour

// retention returns the configured retention window, falling back to
// DefaultAgentRunRetention when unset so an operator who never configures it
// still gets bounded growth.
func (r *AgentRunReconciler) retention() time.Duration {
	if r.Retention > 0 {
		return r.Retention
	}
	return DefaultAgentRunRetention
}

func (r *AgentRunReconciler) createJob(ctx context.Context, run *aktisv1alpha2.AgentRun) (ctrl.Result, error) {
	var rev aktisv1alpha2.AgentRevision
	revKey := types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.RevisionRef}
	if err := r.Get(ctx, revKey, &rev); err != nil {
		if apierrors.IsNotFound(err) {
			return r.markFailed(ctx, run, "RevisionNotFound", fmt.Sprintf("AgentRevision %q not found", run.Spec.RevisionRef))
		}
		return ctrl.Result{}, err
	}
	if !rev.DeletionTimestamp.IsZero() {
		// Being deleted (retention or its Agent's deletion), and held only
		// for runs already using it: don't start a new one on it.
		return r.markFailed(ctx, run, "RevisionNotFound", fmt.Sprintf("AgentRevision %q is being deleted", rev.Name))
	}
	if rev.Spec.Agent.Name != run.Spec.AgentRef {
		return r.markFailed(ctx, run, "RevisionAgentMismatch", fmt.Sprintf("AgentRevision %q belongs to Agent %q, not %q", rev.Name, rev.Spec.Agent.Name, run.Spec.AgentRef))
	}
	if !meta.IsStatusConditionTrue(rev.Status.Conditions, aktisv1alpha2.ConditionReady) {
		// A revision whose skills ConfigMap was refused can never become
		// Ready (its spec, and so its files, are immutable): fail the run
		// rather than wait forever and pin the revision.
		if c := meta.FindStatusCondition(rev.Status.Conditions, aktisv1alpha2.ConditionReady); c != nil && c.Reason == reasonSkillsConfigMapFailed {
			return r.markFailed(ctx, run, "RevisionNotReady", fmt.Sprintf("AgentRevision %q cannot become Ready: %s", rev.Name, c.Message))
		}
		// Not terminal: a revision the Agent controller has just created
		// becomes Ready once its skills ConfigMap exists. Watched, so no
		// requeue is needed.
		return ctrl.Result{}, nil
	}
	w := rev.Spec.Runtime.Workload
	if rev.Spec.Runtime.Type == aktisv1alpha2.RuntimeTypeBuiltin || w == nil {
		return r.markFailed(ctx, run, "NoPodRuntime", fmt.Sprintf("AgentRevision %q is for runtime type %q, which runs in the engine and has no pod", rev.Name, rev.Spec.Runtime.Type))
	}

	var egress *egressPod
	if r.Egress.Enabled {
		var err error
		if egress, err = r.prepareEgress(ctx, run, &rev); err != nil {
			var notReady *egressNotReady
			if errors.As(err, &notReady) {
				logf.FromContext(ctx).Info("waiting for the egress proxy", "agentrun", run.Name, "reason", notReady.msg)
				return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
			}
			var unsupported *egressUnsupported
			if errors.As(err, &unsupported) {
				return r.markFailed(ctx, run, "EgressUnsupported", unsupported.msg)
			}
			return ctrl.Result{}, err
		}
	}

	job, err := buildRunJob(runJobParams{
		// run.Name IS the Job name directly, not "agentrun-"+run.Name: the
		// engine names AgentRuns "agentrun-<agentId>-<uuid>" itself, and a
		// prefix pushed the auto-added job-name pod label past 63 bytes.
		// Job lookup is by owner reference, never by this name.
		jobName:     run.Name,
		namespace:   run.Namespace,
		annotations: sessionIDAnnotations(run.Annotations),
		labels: map[string]string{
			"core.aktis.ai/agentrun":         run.Name,
			"core.aktis.ai/agent":            truncateLabel(run.Spec.AgentRef),
			aktisv1alpha2.AgentRevisionLabel: truncateLabel(rev.Name),
		},
		image:              w.Image,
		serviceAccountName: w.ServiceAccountName,
		command:            w.Command,
		args:               w.Args,
		// The env is bootstrap only (docs/adr/0065 §3): the callback, run id
		// and revision (buildRunJob), telemetry, and the runtime workload's
		// own env. Everything else reaches the agent in its workflow's
		// `config` and first `prompt`.
		staticEnv:      slices.Concat(w.Env, agentTelemetryEnv(run.Name, run.Spec)),
		secretEnv:      mergeSecretEnv(w.SecretEnv, run.Spec.SecretEnv),
		resources:      w.Resources,
		initContainers: w.InitContainers,
		skills:         revisionSkillMounts(&rev),
		callbackURL:    run.Spec.Callback.URL,
		callbackSecret: run.Spec.Callback.SecretRef,
		timeoutSeconds: run.Spec.TimeoutSeconds,
		agentRunID:     run.Name,
		revision:       rev.Name,
		egress:         egress,
	})
	if err != nil {
		return r.markFailed(ctx, run, "InvalidAgentRun", err.Error())
	}

	if err := controllerutil.SetControllerReference(run, job, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Create(ctx, job); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
	}

	run.Status.Phase = aktisv1alpha2.AgentRunPhasePending
	run.Status.JobName = job.Name
	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *AgentRunReconciler) syncJobStatus(ctx context.Context, run *aktisv1alpha2.AgentRun) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	var job batchv1.Job
	jobKey := types.NamespacedName{Namespace: run.Namespace, Name: run.Status.JobName}
	if err := r.Get(ctx, jobKey, &job); err != nil {
		if apierrors.IsNotFound(err) {
			// Job vanished (e.g. TTL cleanup) before we recorded a terminal
			// phase — treat as failed rather than silently going stale.
			return r.markFailed(ctx, run, "JobMissing", fmt.Sprintf("owned Job %q no longer exists", run.Status.JobName))
		}
		return ctrl.Result{}, err
	}

	toolPhase, message := jobPhase(&job, run.Status.Message)
	phase := aktisv1alpha2.AgentRunPhase(toolPhase)
	if phase == aktisv1alpha2.AgentRunPhaseFailed {
		var err error
		if message, err = failedRunMessage(ctx, r.PodReader, &job, run.Status.Phase == aktisv1alpha2.AgentRunPhaseFailed, run.Status.Message); err != nil {
			return ctrl.Result{}, err
		}
	}

	if phase == run.Status.Phase && job.Status.StartTime == nil {
		return ctrl.Result{}, nil
	}

	run.Status.Phase = phase
	run.Status.Message = message
	if job.Status.StartTime != nil {
		run.Status.StartTime = job.Status.StartTime
	}
	if job.Status.CompletionTime != nil {
		run.Status.CompletionTime = job.Status.CompletionTime
	}

	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	log.Info("agentrun status synced", "agentrun", run.Name, "phase", phase)
	return ctrl.Result{}, nil
}

func (r *AgentRunReconciler) markFailed(ctx context.Context, run *aktisv1alpha2.AgentRun, reason, message string) (ctrl.Result, error) {
	run.Status.Phase = aktisv1alpha2.AgentRunPhaseFailed
	run.Status.Message = message
	// meta.SetStatusCondition, not append: it stamps LastTransitionTime (which
	// the CRD schema REQUIRES, so a hand-built condition without it is rejected
	// outright -- "status.conditions[0].lastTransitionTime: Required value") and
	// replaces any existing condition of the same type instead of adding a
	// duplicate, which the schema also rejects since conditions is a map-list
	// keyed by type.
	//
	// Appending raw wedged runs permanently. This function is the ONLY thing that
	// moves a run whose Job has vanished to a terminal phase, so a rejected
	// update meant the run stayed Running forever, was re-reconciled every few
	// minutes, failed the same way, and was never eligible for the retention
	// sweep below -- which only reclaims TERMINAL runs. Observed in production:
	// three AgentRuns and a ToolRun stuck Running for two days, each logging this
	// error on every reconcile. Every other controller here already used this
	// helper; these two were the outliers.
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: run.Generation,
	})
	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *AgentRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &aktisv1alpha2.AgentRun{}, agentRunRevisionIndex, func(o client.Object) []string {
		return []string{o.(*aktisv1alpha2.AgentRun).Spec.RevisionRef}
	}); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&aktisv1alpha2.AgentRun{}).
		Owns(&batchv1.Job{}).
		// A run waiting on a revision that is not Ready yet starts when it is.
		Watches(&aktisv1alpha2.AgentRevision{}, handler.EnqueueRequestsFromMapFunc(r.runsForRevision)).
		Named("agentrun").
		Complete(r)
}

// agentRunRevisionIndex indexes AgentRuns by spec.revisionRef: to start runs
// waiting on a revision, and so revision GC can spare one a live run uses.
const agentRunRevisionIndex = "spec.revisionRef"

func (r *AgentRunReconciler) runsForRevision(ctx context.Context, o client.Object) []reconcile.Request {
	var runs aktisv1alpha2.AgentRunList
	if err := r.List(ctx, &runs, client.InNamespace(o.GetNamespace()), client.MatchingFields{agentRunRevisionIndex: o.GetName()}); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for _, run := range runs.Items {
		if run.Status.JobName == "" && run.Status.Phase == "" {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&run)})
		}
	}
	return reqs
}

// setOwner makes run the controller of an object it creates (Job, egress
// Secret, NetworkPolicy), so reclaiming the run collects them.
func setOwner(run *aktisv1alpha2.AgentRun, obj client.Object, scheme *runtime.Scheme) error {
	return controllerutil.SetControllerReference(run, obj, scheme)
}

// revisionSkillMounts is where a revision's skills appear in the pod: the
// markdown and configMap skills from the revision's skills ConfigMap (one
// volume each, with that skill's keys), oci skills as image volumes.
func revisionSkillMounts(rev *aktisv1alpha2.AgentRevision) []skillMount {
	var out []skillMount
	for i, sk := range rev.Spec.Skills {
		if sk.OCIReference != "" {
			out = append(out, skillMount{name: sk.Name, ociRef: sk.OCIReference})
			continue
		}
		files := skillFilePaths(sk)
		items := make([]corev1.KeyToPath, 0, len(files))
		for j, f := range files {
			items = append(items, corev1.KeyToPath{Key: skillFileKey(i, j), Path: f})
		}
		out = append(out, skillMount{name: sk.Name, configMap: rev.Status.SkillsConfigMap, items: items})
	}
	return out
}

// truncateLabel keeps a label value within 63 characters (names can be up
// to 253). Labels are for humans and selectors; lookups use names.
func truncateLabel(v string) string {
	if len(v) <= 63 {
		return v
	}
	return strings.TrimRight(v[:63], "-.")
}
