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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// The Agent compiler (docs/adr/0065 §2): resolves an Agent's runtime,
// template and every reference into an AgentRevisionSpec, and reports what
// stops it as condition problems. It never writes anything.

// compileReport collects why a compile can't produce a revision, by the
// condition each problem belongs to.
type compileReport struct {
	notAccepted  []problem
	unresolved   []problem
	incompatible []problem
	warnings     []string
}

type problem struct{ reason, message string }

func (r *compileReport) ok() bool {
	return len(r.notAccepted) == 0 && len(r.unresolved) == 0 && len(r.incompatible) == 0
}

func (r *compileReport) refs(reason, format string, a ...any) {
	r.unresolved = append(r.unresolved, problem{reason, fmt.Sprintf(format, a...)})
}

func (r *compileReport) compat(reason, format string, a ...any) {
	r.incompatible = append(r.incompatible, problem{reason, fmt.Sprintf(format, a...)})
}

func (r *compileReport) warn(format string, a ...any) {
	r.warnings = append(r.warnings, fmt.Sprintf(format, a...))
}

// condition summarises problems as one condition: True when there are none,
// else False with the first problem's reason and every message.
func condition(typ string, ps []problem, okReason, okMessage string, generation int64) metav1.Condition {
	c := metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: okReason, Message: okMessage, ObservedGeneration: generation}
	if len(ps) > 0 {
		msgs := make([]string, 0, len(ps))
		for _, p := range ps {
			msgs = append(msgs, p.message)
		}
		c.Status = metav1.ConditionFalse
		c.Reason = ps[0].reason
		c.Message = truncateMessage(strings.Join(msgs, "; "))
	}
	return c
}

// truncateMessage keeps a condition message inside the API's 32768 bytes.
func truncateMessage(m string) string {
	const max = 4096
	if len(m) <= max {
		return m
	}
	return m[:max-3] + "..."
}

// isFalse reports whether conditions carry typ with status False. A missing
// condition is not False: an object that hasn't been reconciled yet doesn't
// block, and its status update re-triggers the compile.
func isFalse(conds []metav1.Condition, typ string) (bool, string) {
	c := meta.FindStatusCondition(conds, typ)
	if c == nil || c.Status != metav1.ConditionFalse {
		return false, ""
	}
	return true, c.Message
}

// compiler holds one compile's inputs and output.
type compiler struct {
	c         client.Client
	cmReader  client.Reader
	agent     *aktisv1alpha2.Agent
	tplNS     string
	approvals aktisv1alpha2.Approval
	report    *compileReport
	spec      *aktisv1alpha2.AgentRevisionSpec
	toolIdx   map[string]int
	origins   map[string]bool
	denied    map[string]bool   // bound MCP servers' origins
	sources   map[string][]byte // spec of each object read, by "<type>/<ns>/<name>"
	files     map[string]string // skills ConfigMap content, by key
	runtime   aktisv1alpha2.RuntimeType
}

// compileAgent compiles an Agent. The error is for API failures only (the
// reconcile is retried); everything about the Agent's own correctness is in
// the report.
func compileAgent(ctx context.Context, c client.Client, cmReader client.Reader, agent *aktisv1alpha2.Agent) (*aktisv1alpha2.AgentRevisionSpec, map[string]string, *compileReport, error) {
	cp := &compiler{
		c: c, cmReader: cmReader, agent: agent, tplNS: agent.Namespace,
		report:  &compileReport{},
		toolIdx: map[string]int{},
		origins: map[string]bool{},
		denied:  map[string]bool{},
		sources: map[string][]byte{},
		files:   map[string]string{},
		spec: &aktisv1alpha2.AgentRevisionSpec{
			Agent:         aktisv1alpha2.RevisionAgent{Name: agent.Name, UID: string(agent.UID), Generation: agent.Generation},
			Access:        agent.Spec.Access,
			Observability: agent.Spec.Observability,
		},
	}
	if id := agent.Spec.AgentIdentity; id.DefaultIdentity != "" || len(id.AllowedIdentities) > 0 {
		cp.spec.Identity = id.DeepCopy()
	}
	if err := cp.addSource("Agent", agent.Namespace, agent.Name, agent.Spec); err != nil {
		return nil, nil, nil, err
	}
	if err := cp.run(ctx); err != nil {
		return nil, nil, nil, err
	}
	cp.spec.SourceDigest = cp.sourceDigest()
	return cp.spec, cp.files, cp.report, nil
}

// addSource records what an object contributed to the compile, for
// sourceDigest.
func (cp *compiler) addSource(kind, ns, name string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	cp.sources[kind+"/"+ns+"/"+name] = b
	return nil
}

// sourceDigest hashes every recorded source in key order.
func (cp *compiler) sourceDigest() string {
	keys := make([]string, 0, len(cp.sources))
	for k := range cp.sources {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00", k, cp.sources[k]) // a hash never fails to write
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

func (cp *compiler) run(ctx context.Context) error {
	ns := cp.agent.Namespace

	// Runtime.
	var rt aktisv1alpha2.AgentRuntime
	if found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: cp.agent.Spec.RuntimeRef.Name}, &rt); err != nil {
		return err
	} else if !found {
		cp.report.refs("RuntimeNotFound", "AgentRuntime %q not found", cp.agent.Spec.RuntimeRef.Name)
	} else {
		if bad, msg := isFalse(rt.Status.Conditions, aktisv1alpha2.ConditionReady); bad {
			cp.report.refs("RuntimeNotReady", "AgentRuntime %q is not Ready: %s", rt.Name, msg)
		}
		cp.runtime = rt.Spec.Type
		cp.spec.Runtime = aktisv1alpha2.RevisionRuntime{
			Name:              rt.Name,
			Type:              rt.Spec.Type,
			Workload:          rt.Spec.Workload.DeepCopy(),
			IdentityProviders: rt.Spec.IdentityProviders,
		}
		cp.spec.Egress.PolicyRefs = append(cp.spec.Egress.PolicyRefs, rt.Spec.EgressPolicyRefs...)
	}

	// Template.
	var tpl *aktisv1alpha2.AgentTemplateSpec
	if cp.agent.Spec.Template.Inline != nil {
		tpl = cp.agent.Spec.Template.Inline
	} else if ref := cp.agent.Spec.Template.Ref; ref != nil {
		var t aktisv1alpha2.AgentTemplate
		found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &t)
		if err != nil {
			return err
		}
		if !found {
			cp.report.refs("TemplateNotFound", "AgentTemplate %q not found", ref.Name)
			return nil
		}
		tpl = &t.Spec
	}
	if tpl == nil {
		cp.report.notAccepted = append(cp.report.notAccepted, problem{"NoTemplate", "spec.template sets neither inline nor ref"})
		return nil
	}
	cp.approvals = tpl.ApprovalDefault
	cp.spec.Catalog = aktisv1alpha2.Catalog{Description: tpl.Description, Input: tpl.Input, OrchestratorPrompt: tpl.OrchestratorPrompt}
	cp.spec.OutputSchema = tpl.OutputSchema.DeepCopy()
	cp.spec.MaxIterations = tpl.MaxIterations
	cp.spec.RuntimeOptions = tpl.RuntimeOptions.DeepCopy()
	cp.spec.ApprovalTimeoutSeconds = tpl.ApprovalTimeoutSeconds

	// System prompt.
	cp.spec.SystemPrompt = tpl.SystemPrompt
	if from := tpl.SystemPromptFrom; from != nil {
		text, ok, err := cp.configMapKey(ctx, cp.tplNS, from.ConfigMapKeyRef)
		if err != nil {
			return err
		}
		if !ok {
			cp.report.refs("SystemPromptNotFound", "systemPromptFrom: ConfigMap %q key %q not found", from.ConfigMapKeyRef.Name, from.ConfigMapKeyRef.Key)
		}
		cp.spec.SystemPrompt = text
	}

	// Model.
	if ref := tpl.ModelConfigRef; ref != nil {
		if err := cp.model(ctx, *ref); err != nil {
			return err
		}
	}

	// Tools, skills, sub-agents.
	for _, b := range tpl.Tools {
		if err := cp.bind(ctx, b, cp.tplNS, "template"); err != nil {
			return err
		}
	}
	for _, sb := range tpl.Skills {
		if err := cp.skill(ctx, sb); err != nil {
			return err
		}
	}
	for _, sa := range tpl.SubAgents {
		if err := cp.subAgent(ctx, sa, "template"); err != nil {
			return err
		}
	}

	// Egress.
	cp.spec.Egress.PolicyRefs = append(cp.spec.Egress.PolicyRefs, cp.agent.Spec.EgressPolicyRefs...)
	cp.spec.Egress.PolicyRefs = dedupeRefs(cp.spec.Egress.PolicyRefs)
	for _, ref := range cp.spec.Egress.PolicyRefs {
		var ep aktisv1alpha2.EgressPolicy
		found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &ep)
		if err != nil {
			return err
		}
		if !found {
			cp.report.refs("EgressPolicyNotFound", "EgressPolicy %q not found", ref.Name)
		}
	}
	// MCP servers are reached only through the workflow, never from the pod
	// (docs/adr/0065 §5): the proxy removes their origins from the run's
	// allowlist, so one the run needs for itself can't be bound as well.
	for o := range cp.denied {
		if cp.origins[o] {
			cp.report.compat("EgressOriginConflict", "origin %s is both required by the agent (its model endpoint) and a bound MCP server's, which the pod may not reach directly", o)
		}
		cp.spec.Egress.DeniedOrigins = append(cp.spec.Egress.DeniedOrigins, o)
	}
	sort.Strings(cp.spec.Egress.DeniedOrigins)
	for o := range cp.origins {
		cp.spec.Egress.Origins = append(cp.spec.Egress.Origins, o)
	}
	sort.Strings(cp.spec.Egress.Origins)

	sort.Slice(cp.spec.Tools, func(i, j int) bool { return cp.spec.Tools[i].Name < cp.spec.Tools[j].Name })
	sort.Slice(cp.spec.SubAgents, func(i, j int) bool { return cp.spec.SubAgents[i].Name < cp.spec.SubAgents[j].Name })

	cp.checkCompatible()
	return nil
}

// get reads obj; found=false on NotFound. It records the object's spec (and
// an MCPServer's discovered tools) for sourceDigest. A sub-agent is the one
// object it reads that it doesn't record: that Agent runs from its own
// revision, and only its description, which is compiled in, matters here.
func (cp *compiler) get(ctx context.Context, key types.NamespacedName, obj client.Object) (bool, error) {
	if err := cp.c.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	var kind string
	var src any
	switch o := obj.(type) {
	case *aktisv1alpha2.Agent:
		return true, nil
	case *aktisv1alpha2.AgentRuntime:
		kind, src = "AgentRuntime", o.Spec
	case *aktisv1alpha2.AgentTemplate:
		kind, src = "AgentTemplate", o.Spec
	case *aktisv1alpha2.ModelConfig:
		kind, src = "ModelConfig", o.Spec
	case *aktisv1alpha2.Tool:
		kind, src = "Tool", o.Spec
	case *aktisv1alpha2.Skill:
		kind, src = "Skill", o.Spec
	case *aktisv1alpha2.EgressPolicy:
		kind, src = "EgressPolicy", o.Spec
	case *aktisv1alpha2.MCPServer:
		kind, src = "MCPServer", struct {
			Spec       aktisv1alpha2.MCPServerSpec       `json:"spec"`
			Discovered []aktisv1alpha2.MCPDiscoveredTool `json:"discoveredTools"`
		}{o.Spec, o.Status.DiscoveredTools}
	default:
		return false, fmt.Errorf("compile: unexpected object type %T", obj)
	}
	return true, cp.addSource(kind, key.Namespace, key.Name, src)
}

// configMapKey reads one ConfigMap key through the uncached reader.
func (cp *compiler) configMapKey(ctx context.Context, ns string, sel aktisv1alpha2.ConfigMapKeySelector) (string, bool, error) {
	cm, err := cp.configMap(ctx, ns, sel.Name)
	if err != nil || cm == nil {
		return "", false, err
	}
	v, ok := cm.Data[sel.Key]
	return v, ok, nil
}

func (cp *compiler) configMap(ctx context.Context, ns, name string) (*corev1.ConfigMap, error) {
	var cm corev1.ConfigMap
	if err := cp.cmReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &cm, nil
}

func (cp *compiler) model(ctx context.Context, ref aktisv1alpha2.ObjectReference) error {
	ns := refNamespace(ref.Namespace, cp.tplNS)
	var mc aktisv1alpha2.ModelConfig
	found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &mc)
	if err != nil {
		return err
	}
	switch {
	case !found:
		cp.report.refs("ModelConfigNotFound", "ModelConfig %s/%s not found", ns, ref.Name)
		return nil
	case !mc.Spec.AllowedNamespaces.Permits(ns, cp.agent.Namespace):
		cp.report.refs("RefNotPermitted", "ModelConfig %s/%s does not allow namespace %q", ns, ref.Name, cp.agent.Namespace)
		return nil
	}
	if bad, msg := isFalse(mc.Status.Conditions, aktisv1alpha2.ConditionReady); bad {
		cp.report.refs("ModelConfigNotReady", "ModelConfig %s/%s is not Ready: %s", ns, ref.Name, msg)
	}
	cp.spec.Model = &aktisv1alpha2.RevisionModel{
		ConfigRef:  aktisv1alpha2.ObjectReference{Name: mc.Name, Namespace: ns},
		Provider:   mc.Spec.Provider,
		Model:      mc.Spec.Model,
		Endpoint:   mc.Spec.Endpoint,
		Credential: mc.Spec.Credential.DeepCopy(),
	}
	endpoint := mc.Spec.Endpoint
	if endpoint == "" {
		endpoint = defaultModelEndpoint[mc.Spec.Provider]
	}
	cp.addOrigin(endpoint)
	return nil
}

// defaultModelEndpoint is each provider's public API, for the implied egress
// origin when a ModelConfig names no endpoint.
var defaultModelEndpoint = map[aktisv1alpha2.ModelProvider]string{
	aktisv1alpha2.ModelProviderAnthropic: "https://api.anthropic.com",
	aktisv1alpha2.ModelProviderOpenAI:    "https://api.openai.com",
}

func (cp *compiler) addOrigin(raw string) {
	if o := originOf(raw); o != "" {
		cp.origins[o] = true
	}
}

// originOf is raw's scheme://host[:port], lowercased; "" if it has none.
func originOf(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return strings.ToLower(u.Scheme + "://" + u.Host)
}

// bind resolves one tool binding made from namespace refNS.
func (cp *compiler) bind(ctx context.Context, b aktisv1alpha2.ToolBinding, refNS, grantedBy string) error {
	ns := refNamespace(b.ToolRef.Namespace, refNS)
	switch b.ToolRef.Kind {
	case aktisv1alpha2.ToolKindTool:
		var t aktisv1alpha2.Tool
		found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: b.ToolRef.Name}, &t)
		if err != nil {
			return err
		}
		switch {
		case !found:
			cp.report.refs("ToolNotFound", "Tool %s/%s not found", ns, b.ToolRef.Name)
			return nil
		case !t.Spec.AllowedNamespaces.Permits(ns, refNS):
			cp.report.refs("RefNotPermitted", "Tool %s/%s does not allow namespace %q", ns, t.Name, refNS)
			return nil
		case !t.Spec.AllowedNamespaces.Permits(ns, cp.agent.Namespace):
			// A binding made through a shared template or Skill must not
			// reach the agent's namespace unless the Tool allows it too.
			cp.report.refs("RefNotPermitted", "Tool %s/%s does not allow the agent's namespace %q", ns, t.Name, cp.agent.Namespace)
			return nil
		}
		if bad, msg := isFalse(t.Status.Conditions, aktisv1alpha2.ConditionReady); bad {
			cp.report.refs("ToolNotReady", "Tool %s/%s is not Ready: %s", ns, t.Name, msg)
		}
		approval := t.Spec.Approval
		if approval == "" {
			approval = cp.approvals
		}
		var agentName string
		if t.Spec.Kind == aktisv1alpha2.ToolExecutionAgent && t.Spec.AgentRef != nil {
			agentName = t.Spec.AgentRef.Name
			if ns == cp.agent.Namespace && agentName == cp.agent.Name {
				cp.report.notAccepted = append(cp.report.notAccepted, problem{"SelfSubAgent", fmt.Sprintf("Tool %s/%s calls this agent itself", ns, t.Name)})
				return nil
			}
		}
		cp.addTool(aktisv1alpha2.RevisionTool{
			Name:        t.Name,
			Kind:        aktisv1alpha2.ToolKindTool,
			Target:      aktisv1alpha2.ObjectReference{Name: t.Name, Namespace: ns},
			Execution:   t.Spec.Kind,
			Agent:       agentName,
			Description: t.Spec.Description,
			Input:       t.Spec.Input,
			InputSchema: t.Spec.InputSchema.DeepCopy(),
			Approval:    approval.Stricter(b.Approval),
			Access:      t.Spec.Access,
			Identity:    t.Spec.Identity.DeepCopy(),
			GrantedBy:   grantedBy,
		})
	case aktisv1alpha2.ToolKindMCPServer:
		return cp.bindMCP(ctx, b, ns, refNS, grantedBy)
	default:
		cp.report.notAccepted = append(cp.report.notAccepted, problem{"UnknownToolKind", fmt.Sprintf("toolRef kind %q", b.ToolRef.Kind)})
	}
	return nil
}

func (cp *compiler) bindMCP(ctx context.Context, b aktisv1alpha2.ToolBinding, ns, refNS, grantedBy string) error {
	var s aktisv1alpha2.MCPServer
	found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: b.ToolRef.Name}, &s)
	if err != nil {
		return err
	}
	switch {
	case !found:
		cp.report.refs("MCPServerNotFound", "MCPServer %s/%s not found", ns, b.ToolRef.Name)
		return nil
	case !s.Spec.AllowedNamespaces.Permits(ns, refNS):
		cp.report.refs("RefNotPermitted", "MCPServer %s/%s does not allow namespace %q", ns, s.Name, refNS)
		return nil
	case !s.Spec.AllowedNamespaces.Permits(ns, cp.agent.Namespace):
		cp.report.refs("RefNotPermitted", "MCPServer %s/%s does not allow the agent's namespace %q", ns, s.Name, cp.agent.Namespace)
		return nil
	}
	if bad, msg := isFalse(s.Status.Conditions, aktisv1alpha2.ConditionAccepted); bad {
		cp.report.refs("MCPServerNotAccepted", "MCPServer %s/%s is not Accepted: %s", ns, s.Name, msg)
	}
	if o := originOf(s.Spec.URL); o != "" {
		cp.denied[o] = true
	}

	policy := map[string]aktisv1alpha2.MCPToolPolicy{}
	for _, p := range s.Spec.Tools {
		policy[p.Name] = p
	}
	discovered := map[string]aktisv1alpha2.MCPDiscoveredTool{}
	for _, d := range s.Status.DiscoveredTools {
		discovered[d.Name] = d
	}

	// Default-deny: a tool is exposed only when listed in spec.tools (and not
	// disabled), or unlisted with spec.exposeUnlistedTools.
	exposed := func(n string) bool {
		if p, listed := policy[n]; listed {
			return !p.Disabled
		}
		return s.Spec.ExposeUnlistedTools
	}

	var names []string
	if len(b.Tools) > 0 {
		for _, n := range b.Tools {
			switch {
			case !exposed(n):
				cp.report.refs("ToolNotExposed", "MCPServer %s/%s does not expose tool %q (not in spec.tools, or disabled)", ns, s.Name, n)
				continue
			case len(discovered) > 0 && discovered[n].Name == "":
				cp.report.refs("ToolNotExposed", "MCPServer %s/%s does not advertise tool %q", ns, s.Name, n)
				continue
			case len(discovered) == 0:
				cp.report.warn("MCPServer %s/%s has not reported its tools yet; %q is bound without a schema", ns, s.Name, n)
			}
			names = append(names, n)
		}
	} else {
		if len(discovered) == 0 {
			cp.report.warn("MCPServer %s/%s has not reported its tools yet; binding all of them grants none until it does", ns, s.Name)
		}
		for n := range discovered {
			if exposed(n) {
				names = append(names, n)
			}
		}
		sort.Strings(names)
	}
	for _, n := range b.RequireApproval {
		if !slices.Contains(names, n) {
			cp.report.refs("ToolNotExposed", "requireApproval names %q, which the MCPServer %s/%s binding does not grant", n, ns, s.Name)
		}
	}

	for _, n := range names {
		p := policy[n]
		access := s.Spec.Access
		if p.Access != nil {
			access = *p.Access
		}
		approval := p.Approval
		if approval == "" {
			approval = s.Spec.Approval
		}
		if approval == "" {
			approval = cp.approvals
		}
		approval = approval.Stricter(b.Approval)
		if slices.Contains(b.RequireApproval, n) {
			approval = aktisv1alpha2.ApprovalAlways
		}
		d := discovered[n]
		cp.addTool(aktisv1alpha2.RevisionTool{
			Name:        mcpToolName(s.Name, n),
			Kind:        aktisv1alpha2.ToolKindMCPServer,
			Target:      aktisv1alpha2.ObjectReference{Name: s.Name, Namespace: ns},
			RemoteName:  n,
			Description: d.Description,
			InputSchema: d.InputSchema.DeepCopy(),
			Approval:    approval,
			Access:      access,
			Identity:    s.Spec.Identity.DeepCopy(),
			GrantedBy:   grantedBy,
		})
	}
	return nil
}

// addTool adds a manifest entry. The same target granted twice (say by the
// template and a skill) is one entry with the stricter approval; two
// different targets under one name is a conflict.
func (cp *compiler) addTool(t aktisv1alpha2.RevisionTool) {
	if i, ok := cp.toolIdx[t.Name]; ok {
		prev := &cp.spec.Tools[i]
		if prev.Kind == t.Kind && prev.Target == t.Target && prev.RemoteName == t.RemoteName {
			prev.Approval = prev.Approval.Stricter(t.Approval)
			return
		}
		cp.report.refs("ToolNameConflict", "tool name %q is granted for both %s %s/%s and %s %s/%s", t.Name, prev.Kind, prev.Target.Namespace, prev.Target.Name, t.Kind, t.Target.Namespace, t.Target.Name)
		return
	}
	cp.toolIdx[t.Name] = len(cp.spec.Tools)
	cp.spec.Tools = append(cp.spec.Tools, t)
}

// mcpToolName is the manifest name of an MCP tool: "<server>__<tool>", with
// characters a model API refuses replaced, capped at 64.
func mcpToolName(server, tool string) string {
	clean := func(s string) string {
		return strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
				return r
			}
			return '_'
		}, s)
	}
	name := clean(server) + "__" + clean(tool)
	if len(name) <= 64 {
		return name
	}
	sum := sha256.Sum256([]byte(server + "/" + tool))
	return name[:55] + "_" + hex.EncodeToString(sum[:])[:8]
}

// skill resolves a Skill binding. Skill refs are same-namespace only
// (docs/adr/0065 §1), so the Skill is in the agent's namespace.
func (cp *compiler) skill(ctx context.Context, sb aktisv1alpha2.SkillBinding) error {
	ns := cp.tplNS
	var sk aktisv1alpha2.Skill
	found, err := cp.get(ctx, types.NamespacedName{Namespace: ns, Name: sb.SkillRef.Name}, &sk)
	if err != nil {
		return err
	}
	if !found {
		cp.report.refs("SkillNotFound", "Skill %s/%s not found", ns, sb.SkillRef.Name)
		return nil
	}
	for _, prev := range cp.spec.Skills {
		if prev.Name == sk.Name {
			cp.report.notAccepted = append(cp.report.notAccepted, problem{"DuplicateSkill", fmt.Sprintf("two skills are named %q (each becomes /etc/aktis/skills/<name>)", sk.Name)})
			return nil
		}
	}
	idx := len(cp.spec.Skills)
	rs := aktisv1alpha2.RevisionSkill{
		Name:             sk.Name,
		SkillRef:         aktisv1alpha2.ObjectReference{Name: sk.Name, Namespace: ns},
		Description:      sk.Spec.Description,
		Path:             aktisv1alpha2.SkillsMountDir + "/" + sk.Name,
		AllowCallerTools: sk.Spec.AllowCallerTools,
	}
	files := map[string]string{} // relative path -> content
	switch {
	case sk.Spec.Markdown != "":
		rs.Markdown = sk.Spec.Markdown
	case sk.Spec.MarkdownFrom != nil:
		text, ok, err := cp.configMapKey(ctx, ns, sk.Spec.MarkdownFrom.ConfigMapKeyRef)
		if err != nil {
			return err
		}
		if !ok {
			cp.report.refs("SkillContentNotFound", "Skill %s/%s: ConfigMap %q key %q not found", ns, sk.Name, sk.Spec.MarkdownFrom.ConfigMapKeyRef.Name, sk.Spec.MarkdownFrom.ConfigMapKeyRef.Key)
			return nil
		}
		if text == "" {
			// An empty key would leave the skill with no files, and an
			// items-less ConfigMap volume mounts every other skill's keys.
			cp.report.refs("SkillContentNotFound", "Skill %s/%s: ConfigMap %q key %q is empty", ns, sk.Name, sk.Spec.MarkdownFrom.ConfigMapKeyRef.Name, sk.Spec.MarkdownFrom.ConfigMapKeyRef.Key)
			return nil
		}
		rs.Markdown = text
	case sk.Spec.Source != nil && sk.Spec.Source.OCI != nil:
		rs.OCIReference = sk.Spec.Source.OCI.Reference
		sum := sha256.Sum256([]byte(rs.OCIReference))
		rs.Digest = "sha256:" + hex.EncodeToString(sum[:])
	case sk.Spec.Source != nil && sk.Spec.Source.ConfigMap != nil:
		src := sk.Spec.Source.ConfigMap
		cm, err := cp.configMap(ctx, ns, src.Name)
		if err != nil {
			return err
		}
		if cm == nil {
			cp.report.refs("SkillContentNotFound", "Skill %s/%s: ConfigMap %q not found", ns, sk.Name, src.Name)
			return nil
		}
		if len(src.Files) == 0 {
			// With no data keys the skill would have no files, and an
			// items-less ConfigMap volume mounts every other skill's keys.
			if len(cm.Data) == 0 {
				cp.report.refs("SkillContentNotFound", "Skill %s/%s: ConfigMap %q has no data keys", ns, sk.Name, src.Name)
				return nil
			}
			maps.Copy(files, cm.Data)
		}
		for _, f := range src.Files {
			v, ok := cm.Data[f.Key]
			if !ok {
				cp.report.refs("SkillContentNotFound", "Skill %s/%s: ConfigMap %q has no key %q", ns, sk.Name, src.Name, f.Key)
				return nil
			}
			files[f.Path] = v
		}
	}
	if rs.Markdown != "" {
		files["SKILL.md"] = skillMarkdownFile(sk.Name, sk.Spec.Description, rs.Markdown)
	}
	if len(files) > 0 {
		paths := make([]string, 0, len(files))
		for p := range files {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		h := sha256.New()
		for j, p := range paths {
			_, _ = fmt.Fprintf(h, "%s\x00%s\x00", p, files[p]) // a hash never fails to write
			cp.files[skillFileKey(idx, j)] = files[p]
		}
		rs.Digest = "sha256:" + hex.EncodeToString(h.Sum(nil))
		if rs.Markdown == "" {
			rs.Files = paths
		}
	}
	cp.spec.Skills = append(cp.spec.Skills, rs)

	grantedBy := "skill:" + ns + "/" + sk.Name
	for _, b := range sk.Spec.Tools {
		if err := cp.bind(ctx, b, ns, grantedBy); err != nil {
			return err
		}
	}
	for _, sa := range sk.Spec.SubAgents {
		if err := cp.subAgent(ctx, sa, grantedBy); err != nil {
			return err
		}
	}
	return nil
}

// skillMarkdownFile is a markdown skill's SKILL.md. Runtimes that load
// skills from disk (Claude Code) need YAML frontmatter with a name and
// description; markdown without frontmatter gets it from the Skill.
func skillMarkdownFile(name, description, markdown string) string {
	if strings.HasPrefix(markdown, "---\n") {
		return markdown
	}
	desc, _ := json.Marshal(description) // a JSON string is a valid YAML scalar
	return "---\nname: " + name + "\ndescription: " + string(desc) + "\n---\n\n" + markdown
}

// skillFilePaths are a revision skill's file paths in key order: SKILL.md
// for a markdown skill, else the bundle's (sorted) files; none for oci.
func skillFilePaths(sk aktisv1alpha2.RevisionSkill) []string {
	switch {
	case sk.OCIReference != "":
		return nil
	case sk.Markdown != "":
		return []string{"SKILL.md"}
	default:
		return sk.Files
	}
}

// skillFileKey is the skills ConfigMap key of skill i's j-th file.
func skillFileKey(i, j int) string { return fmt.Sprintf("s%d-f%d", i, j) }

func (cp *compiler) subAgent(ctx context.Context, sa aktisv1alpha2.SubAgentBinding, grantedBy string) error {
	if sa.AgentRef.Name == cp.agent.Name {
		cp.report.notAccepted = append(cp.report.notAccepted, problem{"SelfSubAgent", "an agent cannot be its own sub-agent"})
		return nil
	}
	for _, prev := range cp.spec.SubAgents {
		if prev.Name == sa.AgentRef.Name {
			return nil
		}
	}
	var sub aktisv1alpha2.Agent
	found, err := cp.get(ctx, types.NamespacedName{Namespace: cp.agent.Namespace, Name: sa.AgentRef.Name}, &sub)
	if err != nil {
		return err
	}
	if !found {
		cp.report.refs("SubAgentNotFound", "sub-agent Agent %q not found", sa.AgentRef.Name)
		return nil
	}
	desc := sa.Description
	if desc == "" {
		if sub.Spec.Template.Inline != nil {
			desc = sub.Spec.Template.Inline.Description
		} else if ref := sub.Spec.Template.Ref; ref != nil {
			var t aktisv1alpha2.AgentTemplate
			// Read directly, not through get: the sub-agent's template is
			// not a source of this revision beyond its description.
			if err := cp.c.Get(ctx, types.NamespacedName{Namespace: cp.agent.Namespace, Name: ref.Name}, &t); err == nil {
				desc = t.Spec.Description
			} else if !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	cp.spec.SubAgents = append(cp.spec.SubAgents, aktisv1alpha2.RevisionSubAgent{Name: sub.Name, Description: desc, GrantedBy: grantedBy})
	return nil
}

// checkCompatible applies the runtime compatibility table (docs/crds.md).
func (cp *compiler) checkCompatible() {
	switch cp.runtime {
	case aktisv1alpha2.RuntimeTypeBuiltin:
		switch {
		case cp.spec.Model == nil:
			cp.report.compat("ModelRequired", "the builtin runtime needs a modelConfigRef")
		case cp.spec.Model.Provider == aktisv1alpha2.ModelProviderAnthropic:
			cp.report.compat("ProviderUnsupported", "the builtin runtime speaks the OpenAI chat API; use provider openai or openai-compatible")
		}
		for _, sk := range cp.spec.Skills {
			if sk.Markdown == "" {
				cp.report.compat("SkillSourceUnsupported", "skill %q is a file bundle; the builtin runtime has no filesystem and takes markdown skills only", sk.Name)
			}
		}
	case aktisv1alpha2.RuntimeTypeClaudeCode:
		if cp.spec.Model != nil && cp.spec.Model.Provider != aktisv1alpha2.ModelProviderAnthropic {
			cp.report.compat("ProviderUnsupported", "the claudeCode runtime needs provider anthropic, not %q", cp.spec.Model.Provider)
		}
	}
}

func refNamespace(ns, def string) string {
	if ns == "" {
		return def
	}
	return ns
}

func dedupeRefs(refs []aktisv1alpha2.LocalObjectReference) []aktisv1alpha2.LocalObjectReference {
	var out []aktisv1alpha2.LocalObjectReference
	seen := map[string]bool{}
	for _, r := range refs {
		if !seen[r.Name] {
			seen[r.Name] = true
			out = append(out, r)
		}
	}
	return out
}

// revisionName is "<agent>-<hash>", the hash over the spec without the
// agent generation, so identical compiles share a revision. The agent part
// is cut so the name fits a label value (63), which the Job's
// core.aktis.ai/revision label and AgentRun lookups carry verbatim.
func revisionName(agentName string, spec *aktisv1alpha2.AgentRevisionSpec) (string, error) {
	cp := spec.DeepCopy()
	cp.Agent.Generation = 0
	b, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	const maxAgent = 63 - len("-0123456789")
	name := agentName
	if len(name) > maxAgent {
		name = strings.TrimRight(name[:maxAgent], "-.")
	}
	return name + "-" + hex.EncodeToString(sum[:])[:10], nil
}
