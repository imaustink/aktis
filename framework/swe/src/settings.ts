import { randomUUID } from "node:crypto";
import { normalizePem } from "@aktis/github-app-auth";

/**
 * What the SWE workflow needs beyond the session: GitHub credentials, the
 * verified target repository, and where to work. Credentials still arrive as
 * the runtime's env/secretEnv (ADR 0065 §5 moves them to the egress proxy);
 * per-agent settings come from the template's `runtimeOptions` and win over
 * the env names they replace (see {@link loadSweSettings}).
 */
export interface SweSettings {
  /**
   * Fine-grained GitHub PAT, or the caller's own token on an identity-linked
   * run (GITHUB_TOKEN). Separate from the model credential.
   */
  githubToken: string;
  /**
   * The caller's GitHub login, resolved by the orchestrator's authorization
   * pre-flight (AGENT_ACTOR_LOGIN, docs/adr/0030 §5). When set the workflow
   * does not look the caller up itself. Empty: the orchestrator supplied none.
   */
  actorLogin: string;
  /**
   * The `owner/repo` the orchestrator's read gate verified before launching
   * (AGENT_TARGET_REPOSITORY). Every App token the run mints is scoped to it.
   * Empty when the orchestrator named none.
   */
  targetRepository: string;
  /** GitHub App credentials; all three or none (GITHUB_APP_ID, _PRIVATE_KEY, _INSTALLATION_ID). */
  githubAppId: string;
  githubAppPrivateKey: string;
  githubAppInstallationId: string;
  /**
   * The App's public slug, used to build the bot's commit identity on a
   * hybrid run (installation tokens can't call `/user`).
   * `runtimeOptions.github.appSlug`, else GITHUB_APP_SLUG.
   */
  githubAppSlug: string;
  /** GitHub API base URL. `runtimeOptions.github.apiUrl`, else GITHUB_API_URL, else https://api.github.com. */
  githubApiUrl: string;
  /** Writable workspace root, under /tmp (SWE_WORKDIR). */
  workdir: string;
  /** Writable HOME for git/gh credentials and the CLI's own config (SWE_HOME). */
  homeDir: string;
  /**
   * AWS CLI profile names to declare in `$HOME/.aws/config`, each resolving
   * to the pod's own credentials (awsConfig.ts). `runtimeOptions.aws.profiles`
   * (a list), else SWE_AWS_PROFILES (comma-separated).
   */
  awsProfiles: string;
  /** Region for those profiles. `runtimeOptions.aws.region`, else SWE_AWS_REGION. */
  awsRegion: string;
  /**
   * The pod's ServiceAccount can read the cluster it runs in
   * (SWE_KUBE_IN_CLUSTER=true, set on the runtime that is granted it). Only
   * shapes the environment note in the task prompt; RBAC is the grant.
   */
  kubeInCluster: boolean;
}

function obj(v: unknown): Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
}

function str(v: unknown): string | undefined {
  return typeof v === "string" && v ? v : undefined;
}

/**
 * Reads the settings from the runtime's env, with the template's
 * `runtimeOptions` (`github.appSlug`, `github.apiUrl`, `aws.profiles`,
 * `aws.region`) taking precedence over the env names they replace.
 */
export function loadSweSettings(
  runtimeOptions: Readonly<Record<string, unknown>> = {},
  env: NodeJS.ProcessEnv = process.env,
): SweSettings {
  const github = obj(runtimeOptions.github);
  const aws = obj(runtimeOptions.aws);
  const profiles = Array.isArray(aws.profiles)
    ? aws.profiles.filter((p): p is string => typeof p === "string").join(",")
    : (env.SWE_AWS_PROFILES ?? "");
  return {
    githubToken: env.GITHUB_TOKEN ?? "",
    actorLogin: env.AGENT_ACTOR_LOGIN ?? "",
    targetRepository: env.AGENT_TARGET_REPOSITORY ?? "",
    githubAppId: env.GITHUB_APP_ID ?? "",
    githubAppPrivateKey: normalizePem(env.GITHUB_APP_PRIVATE_KEY),
    githubAppInstallationId: env.GITHUB_APP_INSTALLATION_ID ?? "",
    githubAppSlug: str(github.appSlug) ?? env.GITHUB_APP_SLUG ?? "",
    githubApiUrl: str(github.apiUrl) ?? env.GITHUB_API_URL ?? "https://api.github.com",
    workdir: env.SWE_WORKDIR ?? `/tmp/swe-${randomUUID()}`,
    homeDir: env.SWE_HOME ?? "/tmp/home",
    awsProfiles: profiles,
    awsRegion: str(aws.region) ?? env.SWE_AWS_REGION ?? "",
    kubeInCluster: env.SWE_KUBE_IN_CLUSTER === "true",
  };
}
