package agentrun

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/aktisai/orchestrator/engines/temporal/internal/audit"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

var GVR = schema.GroupVersionResource{
	Group:    catalog.Group,
	Version:  catalog.Version,
	Resource: "agentruns",
}

// LaunchSpec is one pod-agent episode.
//
// Goal, ReadOnly, Params, Outcome, Launch.IdentityMode and ContentCapture are
// stamped on the AgentRun as a record of the run (kubectl, audit). They no
// longer reach the pod's env: the agent gets them in the `config` and first
// `prompt` its workflow sends after `ready` (docs/adr/0065 §3).
type LaunchSpec struct {
	// Name becomes the AgentRun CR name and the protocol's agent_run_id, and
	// ends the run's callback URL, which is also its agent channel
	// (docs/adr/0064 §3). One value ties all three together.
	Name string
	// AgentRef names the Agent the run is of.
	AgentRef string
	// RevisionRef names the AgentRevision the run starts on: the Agent's
	// serving revision at launch (docs/adr/0065 §2). Its pod is built from it,
	// so later edits to the Agent never change a running agent.
	RevisionRef string
	// Goal is the initial prompt, sets spec.goal.
	Goal string
	// WorkflowID is the workflow the run talks to: with Name, the run
	// identity its callback key is derived from (messaging.DeriveRunKey).
	WorkflowID string
	// CallbackURL is the run's agent channel (AKTIS_CALLBACK_URL in the pod),
	// <base>/callback/<WorkflowID>/<Name>.
	CallbackURL    string
	TimeoutSeconds int32
	// SecretEnv carries caller-scoped credentials by REFERENCE. Values live in
	// the Secret the authorization pre-flight wrote; nothing here is plaintext.
	SecretEnv []toolrun.SecretEnvVar
	// ReadOnly sets spec.readOnly (ADR 0048).
	ReadOnly bool
	// Params sets spec.params: the matched EventTrigger's params in their
	// string form.
	Params map[string]string
	// Outcome sets spec.outcome (docs/adr/0055): which structured outcome a
	// read-only run reports.
	Outcome string
	// Launch sets spec.identityMode and the immutable spec.launch audit
	// record (docs/adr/0049). Zero sets neither.
	Launch audit.Launch
	// ContentCapture sets spec.contentCapture (docs/adr/0050 §5): "content"
	// lets the run's own telemetry record text. Empty writes nothing.
	ContentCapture string
	// OTLPEndpoint sets spec.telemetry.otlpEndpoint (docs/adr/0050 §3c): the
	// collector the run exports to. Empty: the run exports nothing.
	OTLPEndpoint string
	// OwnedSecretNames are Secrets created for THIS launch (the Claude
	// write-back grant) that the AgentRun should own, so Kubernetes collects
	// them with it instead of keeping one per launch forever. Names only.
	OwnedSecretNames []string
}

// Launcher creates AgentRun CRs (core.aktis.ai/v1alpha2). The core-controller
// reconciles each into a Job built from the run's AgentRevision.
type Launcher interface {
	Launch(ctx context.Context, spec LaunchSpec) error
	// GetStatus reads the CR's mirrored status, plus Starting: whether the
	// run's pod is positively seen not to have started its containers yet
	// (unscheduled, pulling images, running init containers).
	GetStatus(ctx context.Context, name string) (toolrun.Status, error)
	// Stop deletes the AgentRun, and with it (owner references) its Job and
	// pod. For a run the workflow has given up on: an agent that starts late,
	// after its cancel was published to nobody, would otherwise do the whole
	// task unobserved. Idempotent: a run already gone is stopped.
	Stop(ctx context.Context, name string) error
}

// podGVR lists a run's pods (by the Job controller's job-name label) to tell
// a pod still starting from an agent that started and stayed silent.
var podGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

// secretGVR is where the Secrets a launch hands to its AgentRun live.
var secretGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

type K8sLauncher struct {
	client    dynamic.Interface
	namespace string
	// masterKey is the gateway's callback master key (AGENT_CALLBACK_SECRET).
	// Only the key derived from it for each run is written anywhere, unless
	// IssueMasterKey is set.
	masterKey string
	// IssueMasterKey writes the master key itself into each run's Secret,
	// for the first rollout of an upgrade from before per-run keys, while
	// old gateway pods may still serve /callback (messaging.IssueRunKey).
	IssueMasterKey bool
}

// NewK8sLauncher launches AgentRuns in namespace. Each run's pod signs its
// channel requests with a key derived from masterKey for that run alone,
// written into the run's own callback Secret (toolrun.EnsureCallbackSecret).
func NewK8sLauncher(client dynamic.Interface, namespace, masterKey string) *K8sLauncher {
	return &K8sLauncher{client: client, namespace: namespace, masterKey: masterKey}
}

func (l *K8sLauncher) Launch(ctx context.Context, spec LaunchSpec) error {
	if spec.Name == "" || spec.AgentRef == "" || spec.RevisionRef == "" || spec.Goal == "" || spec.CallbackURL == "" || spec.WorkflowID == "" {
		return fmt.Errorf("launch spec requires name, agentRef, revisionRef, goal, workflowID, and callbackURL")
	}
	key := messaging.IssueRunKey(l.masterKey, l.IssueMasterKey, messaging.AgentRunKey, spec.WorkflowID, spec.Name)
	if key == "" {
		return fmt.Errorf("launch %s: no callback master key configured", spec.Name)
	}

	crSpec := map[string]any{
		"agentRef":    spec.AgentRef,
		"revisionRef": spec.RevisionRef,
		"goal":        spec.Goal,
		"callback": map[string]any{
			"url": spec.CallbackURL,
			"secretRef": map[string]any{
				"name": toolrun.NewCallbackSecretName(spec.Name),
				"key":  toolrun.CallbackSecretKey,
			},
		},
	}
	if spec.TimeoutSeconds > 0 {
		crSpec["timeoutSeconds"] = int64(spec.TimeoutSeconds)
	}
	if spec.ReadOnly {
		crSpec["readOnly"] = true
	}
	if spec.Outcome != "" {
		crSpec["outcome"] = spec.Outcome
	}
	if len(spec.Params) > 0 {
		params := make(map[string]any, len(spec.Params))
		for k, v := range spec.Params {
			params[k] = v
		}
		crSpec["params"] = params
	}
	if spec.Launch.IdentityMode != "" {
		crSpec["identityMode"] = spec.Launch.IdentityMode
	}
	if spec.ContentCapture != "" {
		crSpec["contentCapture"] = spec.ContentCapture
	}
	if spec.OTLPEndpoint != "" {
		crSpec["telemetry"] = map[string]any{"otlpEndpoint": spec.OTLPEndpoint}
	}
	if launch := launchSpec(spec.Launch); launch != nil {
		crSpec["launch"] = launch
	}
	if len(spec.SecretEnv) > 0 {
		entries := make([]any, len(spec.SecretEnv))
		for i, e := range spec.SecretEnv {
			if e.Name == "" || e.SecretRef.Name == "" || e.SecretRef.Key == "" {
				return fmt.Errorf("launch %s: secretEnv[%d] requires name and secretRef.name/key", spec.Name, i)
			}
			entries[i] = map[string]any{
				"name": e.Name,
				"secretRef": map[string]any{
					"name": e.SecretRef.Name,
					"key":  e.SecretRef.Key,
				},
			}
		}
		crSpec["secretEnv"] = entries
	}

	run := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": catalog.Group + "/" + catalog.Version,
		"kind":       "AgentRun",
		"metadata": map[string]any{
			"name":      spec.Name,
			"namespace": l.namespace,
			"labels": map[string]any{
				"app.kubernetes.io/managed-by": "durable-agents",
			},
		},
		"spec": crSpec,
	}}

	runs := l.client.Resource(GVR).Namespace(l.namespace)
	created, err := runs.Create(ctx, run, metav1.CreateOptions{})
	fresh := err == nil
	if errors.IsAlreadyExists(err) {
		// An activity retry after a successful create. The earlier attempt
		// may have failed before writing the callback Secret or adopting, so
		// do both again: they are idempotent.
		created, err = runs.Get(ctx, spec.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("read AgentRun %s for its callback secret: %w", spec.Name, err)
		}
	} else if err != nil {
		return fmt.Errorf("create AgentRun %s (agent %s): %w", spec.Name, spec.AgentRef, err)
	}
	// Required: without its key the pod cannot reach its workflow at all.
	// A failure deletes a run this attempt created and fails the activity,
	// whose retry creates it afresh; a run nobody can call back from is not
	// left holding its credentials. A run an earlier attempt created may
	// already be running, so it is kept and the retry repeats the write.
	if err := toolrun.EnsureCallbackSecretOrDiscard(ctx, l.client, GVR, created, key, fresh); err != nil {
		return err
	}
	// Required too: a write-back grant stays valid past its expiry only while
	// its AgentRun owner is live (claudeauth.K8sSecretStore.runLive), so an
	// unadopted grant would stop the run's claude.ai login renewing partway
	// through a long run. Discard a run this attempt created and let the
	// retry create it afresh; keep one found already (it may be running
	// fine) and let the retry repeat the idempotent adoption.
	if adopted, err := l.adoptSecrets(ctx, created, spec.OwnedSecretNames); err != nil {
		if !fresh {
			return err
		}
		// Release the grants adopted so far first: otherwise the garbage
		// collector deletes them with the discarded run, and the retry
		// would find nothing to adopt and launch with a dead grant.
		l.releaseSecrets(ctx, created, adopted)
		return toolrun.DiscardRun(ctx, l.client, GVR, created, err)
	}
	return nil
}

// adoptSecrets adds a (non-controller) ownerReference to the AgentRun on each
// named Secret, so the garbage collector deletes them with the run and the
// gateway keeps a grant valid for as long as the run is live.
//
// A failed patch is an error, which the caller turns into a discarded run and
// a retried activity. A Secret that is not there (already swept, or written
// to another namespace) is skipped: there is nothing to renew, and an
// ownerReference can only name an owner in the dependent's own namespace.
//
// A strategic merge patch keyed by uid: it adds this owner without reading the
// Secret's data, keeps any other owners, and repeats harmlessly on a retry.
// It returns the Secrets it did adopt, for releaseSecrets on a failure.
func (l *K8sLauncher) adoptSecrets(ctx context.Context, run *unstructured.Unstructured, names []string) ([]string, error) {
	if len(names) == 0 || run == nil {
		return nil, nil
	}
	uid := run.GetUID()
	if uid == "" {
		// Only a fake client leaves uid empty; the API server always sets it.
		log.Printf("[agentrun] AgentRun %s has no uid; %d secret(s) not adopted", run.GetName(), len(names))
		return nil, nil
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"ownerReferences": []any{map[string]any{
				"apiVersion": catalog.Group + "/" + catalog.Version,
				"kind":       "AgentRun",
				"name":       run.GetName(),
				"uid":        string(uid),
			}},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("build owner patch for AgentRun %s: %w", run.GetName(), err)
	}
	var adopted []string
	seen := map[string]bool{}
	for _, name := range names {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		_, err := l.client.Resource(secretGVR).Namespace(l.namespace).Patch(ctx, name, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
		switch {
		case errors.IsNotFound(err):
			log.Printf("[agentrun] secret %s for AgentRun %s not found in %s; not adopted", name, run.GetName(), l.namespace)
		case err != nil:
			return adopted, fmt.Errorf("adopt secret %s for AgentRun %s: %w", name, run.GetName(), err)
		default:
			adopted = append(adopted, name)
		}
	}
	return adopted, nil
}

// releaseSecrets removes run's ownerReference (by uid) from each named
// Secret, so discarding run does not take them with it. Best effort: a
// Secret it cannot release is logged, and at worst is collected with the
// run, after which the retried launch skips it as not found.
func (l *K8sLauncher) releaseSecrets(ctx context.Context, run *unstructured.Unstructured, names []string) {
	if len(names) == 0 {
		return
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"ownerReferences": []any{map[string]any{"$patch": "delete", "uid": string(run.GetUID())}},
		},
	})
	if err != nil {
		log.Printf("[agentrun] build release patch for AgentRun %s: %v", run.GetName(), err)
		return
	}
	for _, name := range names {
		_, err := l.client.Resource(secretGVR).Namespace(l.namespace).Patch(ctx, name, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
		if err != nil && !errors.IsNotFound(err) {
			log.Printf("[agentrun] release secret %s from discarded AgentRun %s: %v", name, run.GetName(), err)
		}
	}
}

func (l *K8sLauncher) GetStatus(ctx context.Context, name string) (toolrun.Status, error) {
	obj, err := l.client.Resource(GVR).Namespace(l.namespace).Get(ctx, name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return toolrun.Status{Message: "AgentRun not found"}, nil
	}
	if err != nil {
		return toolrun.Status{}, fmt.Errorf("get AgentRun %s: %w", name, err)
	}
	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
	message, _, _ := unstructured.NestedString(obj.Object, "status", "message")
	jobName, _, _ := unstructured.NestedString(obj.Object, "status", "jobName")
	status := toolrun.Status{Phase: phase, Message: message, JobName: jobName}
	if !terminalPhase(phase) {
		status.Starting = l.podStarting(ctx, jobName, toolrun.CallbackSecretNameOf(obj))
	}
	return status, nil
}

// podStarting reports whether the run has no pod yet, or only pods in phase
// Pending (scheduling, image pulls and init containers all count) -- unless a
// container is stuck waiting (podStuck). A Job's
// phase reads Running the moment its pod exists, so the CR alone cannot say
// this: on a fresh node a 5-minute image pull looked exactly like an agent
// that started and never spoke.
//
// Any doubt answers false, which keeps the caller's old behaviour: an unread
// pod list (RBAC, API error) or a Job not created yet is not evidence that the
// pod is still starting.
//
// callbackSecret is the run's own callback Secret. Launch writes it just
// after creating the run, so the pod can be created first and wait on it in
// CreateContainerConfigError; that pod is still starting (the kubelet retries
// until the Secret lands), not stuck.
func (l *K8sLauncher) podStarting(ctx context.Context, jobName, callbackSecret string) bool {
	if jobName == "" {
		return false
	}
	pods, err := l.client.Resource(podGVR).Namespace(l.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil {
		log.Printf("[agentrun] list pods of job %s: %v (treating the run as started)", jobName, err)
		return false
	}
	for _, pod := range pods.Items {
		if phase, _, _ := unstructured.NestedString(pod.Object, "status", "phase"); phase != "Pending" {
			return false
		}
		if podStuck(pod.Object, callbackSecret) {
			return false
		}
	}
	return true
}

// podStuck reports whether a Pending pod is waiting on something that will not
// resolve by itself: a failed pull, a bad image name, a missing credential
// Secret, or a crash-looping init container. Such a pod is not "starting" --
// it must still fail on the agent's ready window rather than wait out the
// startup cap.
//
// The exception is a CreateContainerConfigError about callbackSecret, the
// run's own callback Secret: Launch writes it right after the run, and fails
// (and discards the run) if it cannot, so its absence is a race the kubelet
// resolves on its next retry, bounded by the startup cap.
func podStuck(pod map[string]any, callbackSecret string) bool {
	for _, field := range []string{"initContainerStatuses", "containerStatuses"} {
		statuses, _, _ := unstructured.NestedSlice(pod, "status", field)
		for _, s := range statuses {
			cs, _ := s.(map[string]any)
			reason, _, _ := unstructured.NestedString(cs, "state", "waiting", "reason")
			switch reason {
			case "CreateContainerConfigError":
				message, _, _ := unstructured.NestedString(cs, "state", "waiting", "message")
				if callbackSecret == "" || !strings.Contains(message, `"`+callbackSecret+`"`) {
					return true
				}
			case "ImagePullBackOff", "InvalidImageName", "CreateContainerError", "CrashLoopBackOff":
				return true
			}
		}
	}
	return false
}

func terminalPhase(phase string) bool {
	return phase == "Succeeded" || phase == "Failed"
}

func (l *K8sLauncher) Stop(ctx context.Context, name string) error {
	background := metav1.DeletePropagationBackground
	err := l.client.Resource(GVR).Namespace(l.namespace).Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &background})
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("delete AgentRun %s: %w", name, err)
	}
	return nil
}

// launchSpec renders AgentRun.spec.launch (docs/adr/0049 §3) from the
// pre-flight's audit view. Nil when no decision covered this launch.
//
// Built field by field rather than marshalled whole: identityMode is its own
// spec field, readOnly is too, and an unknown key would be pruned by the
// CRD's structural schema anyway, so naming exactly what the CRD has keeps
// the two from drifting silently.
func launchSpec(l audit.Launch) map[string]any {
	if l.DecisionID == "" && l.LaunchedBy == "" {
		return nil
	}
	out := map[string]any{}
	set := func(k, v string) {
		if v != "" {
			out[k] = v
		}
	}
	set("decisionId", l.DecisionID)
	set("entryPoint", l.EntryPoint)
	set("launchedBy", l.LaunchedBy)
	set("delegatedSubject", l.DelegatedSubject)
	set("trigger", l.Trigger)
	set("requestedIdentityMode", l.RequestedIdentityMode)
	set("identityModeSource", l.IdentityModeSource)
	set("targetRepository", l.TargetRepository)
	set("traceId", l.TraceID)
	set("traceparent", l.Traceparent)
	if l.Sender != nil {
		sender := map[string]any{}
		for k, v := range map[string]string{"provider": l.Sender.Provider, "login": l.Sender.Login, "accountId": l.Sender.AccountID} {
			if v != "" {
				sender[k] = v
			}
		}
		if len(sender) > 0 {
			out["sender"] = sender
		}
	}
	if len(l.Credentials) > 0 {
		creds := make([]any, len(l.Credentials))
		for i, c := range l.Credentials {
			entry := map[string]any{"provider": c.Provider}
			if c.Read != "" {
				entry["read"] = c.Read
			}
			if c.Write != "" {
				entry["write"] = c.Write
			}
			creds[i] = entry
		}
		out["credentials"] = creds
	}
	return out
}
