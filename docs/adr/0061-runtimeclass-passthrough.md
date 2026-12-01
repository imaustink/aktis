# 0061. `runtimeClassName` passthrough: the operator picks the container runtime

Date: 2026-12-01

## Status

Accepted. Phase 2 of issue #386 (running `AgentRun`s on Agent Substrate),
re-landing the isolation half of the closed PR #246 without its agent-sandbox
execution backend.

## Context

Issue #386 moves `AgentRun` toward gVisor through Agent Substrate. That is a
long road: Kubernetes ≥ 1.37, a new execution backend, and changes to how
credentials and run inputs reach an agent. A sandboxed runtime is not tied to
any of that. `runtimeClassName` is a plain `corev1.PodSpec` field, so a
`batch/v1` Job's pod can select gVisor (`runsc`) or Kata exactly as well as a
Substrate actor can — as long as the operator has installed a `RuntimeClass`.

Until now nothing in `ToolSpec` or `AgentSpec` reached
`PodSpec.RuntimeClassName`, so every run used the node's default runtime
whatever else was installed.

Where these workloads run differs too much for the controller to pick a
runtime:

| Environment | What isolation is available |
| ----------- | --------------------------- |
| Homelab (k3s on arm64 Raspberry Pis) | runc; gVisor once `runsc` and a containerd handler are installed per node (#386 Phase 0) |
| [ferry](https://github.com/imaustink/ferry) | a pod is already a VM with its own kernel; a sandboxed runtime would nest a weaker boundary inside a stronger one |
| Managed clusters (EKS, GKE) | whatever the vendor offers (GKE Sandbox, a custom AMI, nothing) |

## Decision

**`Tool.spec.runtimeClassName` and `Agent.spec.runtimeClassName`** pass
through to the run Job's `PodSpec.RuntimeClassName`, over a cluster-wide
default from `AGENT_DEFAULT_RUNTIME_CLASS` (Helm:
`core-controller.runJob.defaultRuntimeClassName`).

Both fields are `*string`, with three states:

| Value | Meaning |
| ----- | ------- |
| unset | inherit `AGENT_DEFAULT_RUNTIME_CLASS`, if set |
| `""` | the cluster's default runtime, opting out of that default |
| `"<name>"` | that RuntimeClass |

The empty string is why the field is a pointer: a cluster-wide default is
the control an operator usually wants, but some workload will not survive a
sandboxed runtime (#386's spike measured mocha at about 3x slower under
gVisor), and "unset" cannot say "not this one."

Resolution happens once, in `resolveRuntimeClassName`, called by the shared
`buildRunJob`, so `ToolRun` and `AgentRun` cannot disagree.

### What this deliberately does not do

- **No existence check.** The name must be a DNS subdomain (the CRD
  enforces it, and the controller fails a run whose resolved name — including
  `AGENT_DEFAULT_RUNTIME_CLASS` — is malformed, instead of retrying a Job the
  API server would reject), but the controller does not check that the
  RuntimeClass exists. RuntimeClass is cluster-scoped and the controller has no read
  access to it, and the runtime inventory is the operator's. A name that does
  not exist makes the API server reject the Job's pod (`FailedCreate` events
  on the Job); the run never starts and fails when the Job's
  `activeDeadlineSeconds` passes.
- **No per-run override.** The field is on `Tool`/`Agent`, not
  `ToolRun`/`AgentRun`, so a caller cannot select a weaker runtime than the
  catalog entry asked for.
- **Not on an agent-backed Tool.** A Tool with `agentRef` runs as its Agent;
  a CEL rule rejects `runtimeClassName` there rather than silently ignoring
  it.
- **No opinion about which runtime.** gVisor, Kata or a vendor sandbox are
  all just a string here.

## Consequences

Sandboxing every run is one Helm value, and exempting a workload that breaks
under it is one field. With nothing configured, no `runtimeClassName` is set
and pods run exactly as before. The later Substrate backend for `AgentRun`
(#386 Phase 4) brings its own gVisor; this field keeps meaning "the runtime
for Job-backed runs," which includes every `ToolRun`.

A sandboxed runtime defends against container escape. It does nothing about
a container misusing access it legitimately holds — a mounted ServiceAccount
token, for one. That is handled separately: the community-components chart
now defaults `automountServiceAccountToken` to false for components that never
call the Kubernetes API (`docs/security.md` §3).
