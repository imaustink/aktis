// Command integration-gateway relays webhooks and cron ticks from
// EventSources to agent-orchestrator and runs each accepted event's run as a
// Temporal workflow (docs/adr/0048, 0057, 0063), and serves the identity-link,
// Claude credential and Connections flows. Port of the TypeScript gateway's
// index.ts: same environment, same opt-in features and the same
// fail-closed checks on a partial configuration.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/config"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/connections"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/eventsources"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/identity"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/runs"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/server"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
	"github.com/aktisai/orchestrator/engines/temporal/internal/kubeconfig"
	"github.com/aktisai/orchestrator/engines/temporal/internal/telemetry"
)

const (
	// ensureEvery is how often the conflict sweeps and the Claude credential
	// sweep are re-ensured (a source that appears is picked up within it).
	ensureEvery = time.Minute
	// grantSweepEvery is how often expired Claude write-back grants are
	// collected, and grantSweepGrace how long past expiry one is kept.
	grantSweepEvery = 10 * time.Minute
	grantSweepGrace = time.Hour
	// shutdownDrain bounds the wait for in-flight requests at shutdown.
	shutdownDrain = 15 * time.Second
)

func main() {
	if err := run(); err != nil {
		log.Printf("integration-gateway: %v", err)
		os.Exit(1)
	}
}

// features is what the configuration enables, decided (and checked) before
// anything is built, so a misconfiguration fails at startup naming what is
// missing.
type features struct {
	orchestratorOIDC bool
	identityLink     bool
	sessionPage      bool
	claudeAuth       bool
	connections      bool
	// authCodeProviders are the authorization-code identity-link providers
	// that can be enabled (GATEWAY_PUBLIC_URL is set).
	authCodeProviders []idlink.OAuthProviderConfig
	warnings          []string
}

// plan applies index.ts's startup checks. A PARTIAL configuration of an
// opt-in feature fails closed (a typo'd Secret/values file is far likelier
// than an intentional partial setup); a feature that is configured but whose
// prerequisites are not is a warning, and stays off.
func plan(cfg config.Config, getenv func(string) string) (features, error) {
	var f features
	var err error

	// OIDC client_credentials fields (automatic token fetch/refresh) are an
	// opt-in alternative to the static GATEWAY_ORCHESTRATOR_TOKEN.
	if f.orchestratorOIDC, err = cfg.OrchestratorAuth(); err != nil {
		return f, err
	}

	// Identity-link (docs/adr/0022) is opt-in, so it must never be
	// unconditionally required -- only a PARTIAL configuration fails.
	// Linked credentials live in Kubernetes Secrets (docs/adr/0034).
	if f.identityLink, err = identityLinkEnabled(cfg); err != nil {
		return f, err
	}

	if cfg.SenderAssertionSecret == "" {
		f.warnings = append(f.warnings, "GATEWAY_SENDER_ASSERTION_SECRET is not set -- the sender login is relayed to agent-orchestrator UNSIGNED. "+
			"That login selects the caller's principal and therefore which stored credentials a run receives, so anything "+
			"holding this gateway's /invoke token could name an arbitrary login. Set it (and the orchestrator's matching "+
			"AGENT_SENDER_ASSERTION_SECRET) to have the orchestrator require a verified assertion (docs/adr/0030).")
	}

	publicBase := strings.TrimRight(cfg.PublicURL, "/")
	if f.identityLink {
		providers := idlink.LoadOAuthProviders(getenv)
		if cfg.PublicURL != "" {
			for _, p := range providers {
				// The GitHub entry (GITHUB_OAUTH_CLIENT_ID) is a device-flow
				// provider, served by the GitHub linker, not an authorization
				// -code one.
				if p.Kind == idlink.FlowAuthCode {
					f.authCodeProviders = append(f.authCodeProviders, p)
				}
			}
		} else if len(providers) > 0 {
			// Configured but unusable, which is worth saying loudly: the
			// symptom is otherwise a link button that reports an unsupported
			// provider.
			f.warnings = append(f.warnings, "OAuth identity-link providers are configured but GATEWAY_PUBLIC_URL is "+
				"unset, so no redirect URI can be derived and none of them are enabled.")
		}
	}

	// Session page (issue #81): only once a public base URL is configured.
	f.sessionPage = cfg.PublicURL != ""

	if cfg.CRDNamespace == "" {
		f.warnings = append(f.warnings, "CRD_NAMESPACE is not set -- no EventSources are loaded, so every event route answers 404.")
	}

	// docs/adr/0057: every accepted event's run is a Temporal workflow.
	if cfg.TemporalAddress == "" {
		return f, errors.New("TEMPORAL_ADDRESS is not set: the gateway runs each accepted event's run as a Temporal workflow (docs/adr/0057)")
	}

	// Claude-auth (docs/adr/0027) is opt-in and layered on identity-link and
	// the session page's public URL: enabled without them, every delegation
	// needing a per-user token would have nowhere to send the user.
	if cfg.ClaudeAuthEnabled && !(f.identityLink && f.sessionPage) {
		return f, errors.New("GATEWAY_CLAUDE_AUTH_ENABLED=true requires identity-link (GATEWAY_IDENTITY_LINK_TOKEN/GITHUB_APP_CLIENT_ID/IDENTITY_LINK_ENCRYPTION_KEY) and GATEWAY_PUBLIC_URL to also be configured")
	}
	f.claudeAuth = cfg.ClaudeAuthEnabled

	// Connections page (docs/adr/0046): opt-in by configuring its OIDC
	// client; every piece is required.
	set := 0
	for _, v := range []string{cfg.ConnectionsOIDCIssuer, cfg.ConnectionsOIDCClientID, cfg.ConnectionsOIDCClientSecret} {
		if v != "" {
			set++
		}
	}
	switch {
	case set == 3 && (!f.identityLink || publicBase == "" || cfg.IdentityLinkStateSecret == ""):
		f.warnings = append(f.warnings, "Connections page OIDC is configured but identity-link, GATEWAY_PUBLIC_URL or "+
			"IDENTITY_LINK_STATE_SECRET is not, so the page is disabled.")
	case set == 3:
		f.connections = true
		if cfg.ConnectionsAllowUnverifiedEmail {
			f.warnings = append(f.warnings, "Connections page accepts UNVERIFIED IdP emails (GATEWAY_CONNECTIONS_ALLOW_UNVERIFIED_EMAIL).")
		}
	case set > 0:
		f.warnings = append(f.warnings, "Connections page is partially configured -- GATEWAY_CONNECTIONS_OIDC_ISSUER, _CLIENT_ID and "+
			"_CLIENT_SECRET must all be set -- so it is disabled.")
	}
	return f, nil
}

// identityLinkEnabled: all three identity-link fields set enables it, none
// leaves it off, and some is an error naming the missing ones.
func identityLinkEnabled(cfg config.Config) (bool, error) {
	fields := []struct{ name, value string }{
		{"GATEWAY_IDENTITY_LINK_TOKEN", cfg.IdentityLinkToken},
		{"GITHUB_APP_CLIENT_ID", cfg.GitHubAppClientID},
		{"IDENTITY_LINK_ENCRYPTION_KEY", cfg.IdentityLinkEncryptionKey},
	}
	var missing []string
	for _, f := range fields {
		if f.value == "" {
			missing = append(missing, f.name)
		}
	}
	if len(missing) > 0 && len(missing) < len(fields) {
		return false, fmt.Errorf("partial identity-link configuration -- missing: %s", strings.Join(missing, ", "))
	}
	return len(missing) == 0, nil
}

// clusterAPIs is the Kubernetes client, built once and only when a feature
// asks for it, so a deployment that needs none never needs a ServiceAccount
// token or the RBAC Role -- and a missing one fails the feature that asked.
type clusterAPIs struct {
	once      sync.Once
	rest      *rest.Config
	clientset *kubernetes.Clientset
	err       error
}

func (c *clusterAPIs) get() (*rest.Config, *kubernetes.Clientset, error) {
	c.once.Do(func() {
		c.rest, c.err = kubeconfig.Load()
		if c.err != nil {
			c.err = fmt.Errorf("load kube config: %w", c.err)
			return
		}
		c.clientset, c.err = kubernetes.NewForConfig(c.rest)
	})
	return c.rest, c.clientset, c.err
}

func dialTemporal(cfg config.Config) (client.Client, error) {
	opts := client.Options{HostPort: cfg.TemporalAddress, Namespace: cfg.TemporalNamespace}
	// docs/adr/0050 §3a: workflow and activity spans from the SDK's own
	// replay-safe interceptor, only when traces go somewhere.
	if telemetry.Enabled() {
		interceptor, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{})
		if err != nil {
			return nil, fmt.Errorf("tracing interceptor: %w", err)
		}
		opts.Interceptors = append(opts.Interceptors, interceptor)
	}
	return client.Dial(opts)
}

func run() error {
	cfg := config.FromEnv(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// docs/adr/0050 §4: spans for each delivery, exported only when the
	// chart sets OTEL_EXPORTER_OTLP_ENDPOINT.
	shutdownTelemetry := telemetry.Setup(ctx, "integration-gateway")
	defer func() {
		flush, cancelFlush := context.WithTimeout(context.Background(), 2*time.Second)
		_ = shutdownTelemetry(flush)
		cancelFlush()
	}()

	f, err := plan(cfg, os.Getenv)
	if err != nil {
		return err
	}
	for _, w := range f.warnings {
		log.Printf("WARNING: %s", w)
	}

	ghAuth := githubapp.AuthConfig{
		GithubToken:             cfg.GitHubToken,
		GithubAppID:             cfg.GitHubAppID,
		GithubAppPrivateKey:     cfg.GitHubAppPrivateKey,
		GithubAppInstallationID: cfg.GitHubAppInstallationID,
		GithubAPIURL:            cfg.GitHubAPIURL,
	}

	// Prod-grade identity sources (GitHub team membership; collaborator
	// permission for personal-account repos), each only when configured, in
	// front of the static allowlist.
	resolverOpts := identity.APIResolverOptions{Auth: ghAuth, GithubAPIURL: cfg.GitHubAPIURL, BotLogin: cfg.GitHubBotLogin}
	var primaries []identity.Resolver
	if teamRoles := identity.LoadTeamRoles(cfg.GitHubTeamRoles); len(teamRoles) > 0 {
		primaries = append(primaries, identity.NewTeamMembershipResolver(teamRoles, resolverOpts))
	}
	if permissionRoles := identity.LoadPermissionRoles(cfg.GitHubCollaboratorRoles); len(permissionRoles) > 0 {
		primaries = append(primaries, identity.NewCollaboratorPermissionResolver(permissionRoles, resolverOpts))
	}
	identityResolver := identity.NewCompositeResolver(primaries,
		identity.NewStaticResolver(identity.LoadGithubIdentities(cfg.GitHubIdentities), cfg.GitHubBotLogin))

	// Automatic token fetch/refresh when the OIDC fields are configured;
	// otherwise the static token.
	token := orchestrator.StaticToken(cfg.OrchestratorToken)
	if f.orchestratorOIDC {
		provider := orchestrator.NewOIDCTokenProvider(orchestrator.OIDCTokenOptions{
			TokenEndpoint: cfg.OrchestratorOIDCTokenEndpoint,
			ClientID:      cfg.OrchestratorOIDCClientID,
			ClientSecret:  cfg.OrchestratorOIDCClientSecret,
			Resource:      cfg.OrchestratorOIDCResource,
		})
		token = provider.Token
	}
	orchestratorClient := orchestrator.New(orchestrator.Options{
		BaseURL:               cfg.OrchestratorURL,
		Token:                 token,
		PollInterval:          cfg.PollInterval,
		PollTimeout:           cfg.PollTimeout,
		SenderAssertionSecret: cfg.SenderAssertionSecret,
	})
	githubClient := github.NewClient(github.ClientOptions{Auth: ghAuth})

	cluster := &clusterAPIs{}

	var identityLinkStore *idlink.K8sSecretStore
	var identityLinkLinker *idlink.GithubLinker
	var authCodeLinkers []idlink.ProviderFlows
	if f.identityLink {
		key, err := credstore.ParseKey(cfg.IdentityLinkEncryptionKey)
		if err != nil {
			return fmt.Errorf("IDENTITY_LINK_ENCRYPTION_KEY: %w", err)
		}
		_, clientset, err := cluster.get()
		if err != nil {
			return fmt.Errorf("identity-link store: %w", err)
		}
		identityLinkStore, err = idlink.NewK8sSecretStore(key, idlink.K8sStoreOptions{Client: clientset.CoreV1(), Namespace: cfg.CredentialNamespace})
		if err != nil {
			return fmt.Errorf("identity-link store: %w", err)
		}
		log.Printf("Using Kubernetes Secret identity-link store in namespace %s (durable across restarts, docs/adr/0034)", cfg.CredentialNamespace)

		identityLinkLinker = idlink.NewGithubLinker(idlink.GithubLinkerOptions{
			ClientID:     cfg.GitHubAppClientID,
			Scope:        cfg.DeviceFlowScope,
			Store:        identityLinkStore,
			ClientSecret: cfg.GitHubAppClientSecret,
			StateSecret:  cfg.IdentityLinkStateSecret,
			RedirectURI:  cfg.GitHubOAuthRedirectURI,
			// Without these a GitHub Enterprise Server deployment would send
			// its users to github.com's OAuth host and REST API.
			GithubBaseURL: cfg.GitHubBaseURL,
			APIBaseURL:    cfg.GitHubAPIURL,
		})

		// The callback route is /identity-link/:provider/callback for every
		// provider, so the redirect URI is derived rather than configured;
		// it still has to match what is registered with the provider, which
		// is why startup says what it derived.
		publicBase := strings.TrimRight(cfg.PublicURL, "/")
		for _, p := range f.authCodeProviders {
			redirectURI := publicBase + "/identity-link/" + p.Name + "/callback"
			linker, err := idlink.NewAuthCodeLinker(idlink.AuthCodeLinkerOptions{
				Config:      p,
				Store:       identityLinkStore,
				StateSecret: cfg.IdentityLinkStateSecret,
				RedirectURI: redirectURI,
			})
			if err != nil {
				return err
			}
			authCodeLinkers = append(authCodeLinkers, linker)
			log.Printf("identity-link provider %q enabled; its app must register %s", p.Name, redirectURI)
		}
	}

	// EventSources (ADR 0048): the event routes exist only for sources this
	// gateway can see. A failed initial list is fatal: starting with an
	// empty table would 404 real deliveries until the first relist.
	var eventSources *eventsources.CRDRegistry
	var eventSecrets eventsources.SecretLookup
	var tickAuth eventsources.TokenAuthenticator
	if cfg.CRDNamespace != "" {
		restConfig, clientset, err := cluster.get()
		if err != nil {
			return fmt.Errorf("event sources: %w", err)
		}
		dynamicClient, err := dynamic.NewForConfig(restConfig)
		if err != nil {
			return fmt.Errorf("event sources: build dynamic client: %w", err)
		}
		eventSources = eventsources.NewCRDRegistry(eventsources.TableOptions{
			Client: dynamicClient, Namespace: cfg.CRDNamespace, Group: cfg.CRDGroup, Version: cfg.CRDVersion,
		})
		eventSecrets = eventsources.NewSecretKeyReader(clientset.CoreV1(), cfg.CRDNamespace, eventsources.SecretKeyReaderOptions{})
		keys, err := eventsources.KubeIssuerKeySource(restConfig)
		if err != nil {
			return fmt.Errorf("tick authentication: %w", err)
		}
		tickAuth = eventsources.NewJWKSAuthenticator(keys, eventsources.TickTokenAudience, nil)
		if err := eventSources.Start(ctx); err != nil {
			return fmt.Errorf("event sources: %w", err)
		}
		defer eventSources.Stop()
		log.Printf("Serving EventSources (%s/%s) from namespace %s; cron ticks authenticate as their ServiceAccount (issuer keys, audience %s)",
			cfg.CRDGroup, cfg.CRDVersion, cfg.CRDNamespace, eventsources.TickTokenAudience)
	}

	temporalClient, err := dialTemporal(cfg)
	if err != nil {
		return fmt.Errorf("dial temporal at %s: %w", cfg.TemporalAddress, err)
	}
	defer temporalClient.Close()
	temporalRuns := &runs.TemporalRuns{
		Client:    temporalClient,
		TaskQueue: cfg.TemporalTaskQueue,
		Settings:  runs.NewRunSettings(cfg.PollTimeout, cfg.ResumeWait, cfg.HeldEventStateCheckInterval, cfg.ChecksPollInterval),
	}
	log.Printf("Event runs on Temporal %s (namespace %s, task queue %s)", cfg.TemporalAddress, cfg.TemporalNamespace, cfg.TemporalTaskQueue)

	var claudeStore *claudeauth.K8sSecretStore
	var claudeKey []byte
	var claudeCredentials *runs.TemporalClaudeCredentials
	opts := server.Options{}
	if f.claudeAuth {
		if claudeKey, err = credstore.ParseKey(cfg.IdentityLinkEncryptionKey); err != nil {
			return fmt.Errorf("IDENTITY_LINK_ENCRYPTION_KEY: %w", err)
		}
		// A due `login` credential is refreshed by the subject's one Temporal
		// workflow, shared by every replica.
		claudeCredentials = &runs.TemporalClaudeCredentials{Client: temporalClient, TaskQueue: cfg.TemporalTaskQueue, Key: claudeKey}
		restConfig, clientset, err := cluster.get()
		if err != nil {
			return fmt.Errorf("claude credential store: %w", err)
		}
		dynamicClient, err := dynamic.NewForConfig(restConfig)
		if err != nil {
			return fmt.Errorf("claude credential store: build dynamic client: %w", err)
		}
		if claudeStore, err = claudeauth.NewK8sSecretStore(claudeKey, claudeauth.K8sStoreOptions{
			Client: clientset.CoreV1(), Namespace: cfg.CredentialNamespace,
			// A run's grant lasts as long as the AgentRun that adopted it.
			RunLive: claudeauth.AgentRunLiveness(dynamicClient, cfg.CredentialNamespace, cfg.CRDGroup, nil),
		}); err != nil {
			return fmt.Errorf("claude credential store: %w", err)
		}
		// Both flows need the same `claude` CLI in this image and the same
		// PTY mechanics; without the login flow, mode=login 501s forever.
		opts.ClaudeAuthFlows = claudeauth.NewSetupTokenFlows(claudeauth.FlowOptions{})
		opts.ClaudeLoginFlows = claudeauth.NewLoginFlows(claudeauth.FlowOptions{})
		opts.ClaudeAuthStore = claudeStore
		opts.ClaudeCredentialRefreshes = claudeCredentials
		log.Printf("Claude Code per-user OAuth linking enabled (setup-token + full-login/Remote Control)")
	}

	if f.connections {
		_, clientset, err := cluster.get()
		if err != nil {
			return fmt.Errorf("connections page: %w", err)
		}
		publicBase := strings.TrimRight(cfg.PublicURL, "/")
		redirectURI := publicBase + "/connections/callback"
		opts.Connections = &server.ConnectionsOptions{
			Store:     identityLinkStore,
			Directory: connections.NewK8sSecretPrincipalDirectory(clientset.CoreV1(), cfg.CredentialNamespace),
			OIDC: connections.NewOIDCLoginClient(connections.OIDCConfig{
				Issuer:               cfg.ConnectionsOIDCIssuer,
				ClientID:             cfg.ConnectionsOIDCClientID,
				ClientSecret:         cfg.ConnectionsOIDCClientSecret,
				RedirectURI:          redirectURI,
				Scopes:               cfg.ConnectionsOIDCScopes,
				AllowUnverifiedEmail: cfg.ConnectionsAllowUnverifiedEmail,
			}, nil, nil),
			// Derived from the state secret so the page needs no Secret key
			// of its own; rotating that secret signs everyone out.
			CookieKey:      connections.DeriveKey(cfg.IdentityLinkStateSecret, "connections-cookie"),
			SessionTTL:     cfg.ConnectionsSessionTTL,
			GithubAuthCode: cfg.GitHubOAuthRedirectURI != "" && cfg.GitHubAppClientSecret != "",
		}
		log.Printf("Connections page enabled at %s/connections (OIDC issuer %s; register redirect URI %s)",
			publicBase, cfg.ConnectionsOIDCIssuer, redirectURI)
	}

	if eventSources != nil {
		opts.EventSources = eventSources
	}
	opts.Secrets = eventSecrets
	if tickAuth != nil {
		opts.TickAuthenticator = tickAuth
		opts.TickNamespace = cfg.CRDNamespace
	}
	opts.IdentityResolver = identityResolver
	if identityLinkStore != nil {
		// docs/adr/0049 §5: a verified sender's account id -> the subject
		// their links live under.
		opts.SenderSubjects = identityLinkStore
	}
	opts.Orchestrator = orchestratorClient
	opts.GitHub = githubClient
	if identityLinkLinker != nil {
		opts.IdentityLinkLinker = identityLinkLinker
		opts.IdentityLinkToken = cfg.IdentityLinkToken
	}
	opts.IdentityLinkAuthCodeLinkers = authCodeLinkers
	if f.sessionPage {
		// One workflow per page on this gateway's own task queue
		// (docs/adr/0064 §2): pages survive restarts and are shared by
		// every replica.
		opts.SessionPages = &sessionpage.TemporalStore{Client: temporalClient, TaskQueue: cfg.TemporalTaskQueue}
		opts.PublicBaseURL = cfg.PublicURL
		log.Printf("Session pages enabled at %s (Temporal)", cfg.PublicURL)
	}
	opts.Runs = temporalRuns
	opts.ResumeWait = cfg.ResumeWait
	opts.RunEventMaxDepth = cfg.RunEventMaxDepth
	opts.RunEventMaxSegments = cfg.RunEventMaxSegments
	opts.ClaudeCredentialRefreshDisabled = !cfg.ClaudeCredentialRefreshEnabled
	opts.ClaudeCredentialRefreshMargin = cfg.ClaudeCredentialRefreshMargin
	opts.ClaudeAcceptLegacyRefresh = cfg.ClaudeAcceptLegacyRefresh
	if !cfg.ClaudeCredentialRefreshEnabled && opts.ClaudeLoginFlows != nil {
		log.Printf("WARNING: claude-auth credential refresh is off (GATEWAY_CLAUDE_CREDENTIAL_REFRESH=false). The gateway is the only thing that renews a Remote Control login, so a linked login expires mid-run and its requests fail until the human links again")
	}
	if cfg.ClaudeAcceptLegacyRefresh && opts.ClaudeLoginFlows != nil {
		log.Printf("claude-auth also accepts in-pod login write-backs at /claude-auth/api/refresh (GATEWAY_CLAUDE_ACCEPT_LEGACY_REFRESH); turn this off once Remote Control runs launched before the upgrade have finished")
	}
	srv := server.New(opts)

	claudeActivities := &runs.ClaudeActivities{
		SweepInterval: cfg.ClaudeCredentialSweepInterval,
		SweepMargin:   cfg.ClaudeCredentialSweepMargin,
	}
	if claudeStore != nil {
		claudeActivities.Renewer = claudeauth.NewRenewer(claudeauth.RenewerOptions{Store: claudeStore, Disabled: !cfg.ClaudeCredentialRefreshEnabled})
		claudeActivities.Key = claudeKey
	}
	w := runs.NewWorker(temporalClient, cfg.TemporalTaskQueue,
		&runs.Activities{Effects: srv.Effects(), Queues: temporalRuns, Logf: func(line string) { log.Print(line) }},
		claudeActivities)
	stopWorker := make(chan any)
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(stopWorker) }()

	// docs/adr/0055 §1: one sweep workflow per `conflicts` source; a source
	// that appears is picked up within a minute, one that goes away ends its
	// own. The Claude credential sweep is one workflow, started if not
	// running by every replica, and re-checked with the conflict sweeps so
	// one that ended comes back. A store that cannot enumerate stands the
	// sweep down, out loud.
	conflictSources := func() []string {
		var out []string
		if eventSources != nil {
			for _, s := range eventSources.All() {
				if s.Kind == eventsources.KindConflicts {
					out = append(out, s.Name)
				}
			}
		}
		return out
	}
	_, enumerates := any(claudeStore).(claudeauth.Enumerator)
	claudeSweepable := claudeCredentials != nil && cfg.ClaudeCredentialRefreshEnabled && claudeStore != nil && enumerates
	if claudeCredentials != nil && cfg.ClaudeCredentialRefreshEnabled && !claudeSweepable {
		log.Printf("[claude-refresh] sweep disabled: this credential store cannot enumerate subjects")
	}
	ensure := func() {
		temporalRuns.EnsureConflictSweeps(ctx, conflictSources())
		if claudeSweepable {
			claudeCredentials.EnsureSweep(ctx, cfg.ClaudeCredentialSweepInterval)
		}
	}
	// Write-back grants outlive their window unless something deletes them
	// (Kubernetes has no TTL on a Secret, and a grant whose run never
	// launched has no owner). Expired grants already resolve to nothing, so
	// this only collects garbage. Every replica runs it; deletes are
	// idempotent.
	sweepGrants := func() {
		if claudeStore == nil {
			return
		}
		n, err := claudeStore.SweepExpiredWritebackTokens(ctx, time.Now(), grantSweepGrace)
		if err != nil {
			log.Printf("[claude-auth] write-back grant sweep failed: %v", err)
		} else if n > 0 {
			log.Printf("[claude-auth] deleted %d expired write-back grant(s)", n)
		}
	}
	var periodic sync.WaitGroup
	periodic.Add(1)
	go func() {
		defer periodic.Done()
		go ensure()
		sweepGrants()
		ensureTick := time.NewTicker(ensureEvery)
		grantTick := time.NewTicker(grantSweepEvery)
		defer ensureTick.Stop()
		defer grantTick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ensureTick.C:
				ensure()
			case <-grantTick.C:
				sweepGrants()
			}
		}
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe(cfg.HTTPPort) }()
	log.Printf("integration-gateway listening on :%d", cfg.HTTPPort)

	var runErr error
	select {
	case err := <-served:
		runErr = err
		if runErr == nil {
			runErr = errors.New("HTTP server stopped")
		}
	case err := <-workerDone:
		// A worker that stops runs no workflow: say so and let the pod
		// restart.
		close(stopWorker)
		stopWorker = nil
		runErr = fmt.Errorf("temporal worker stopped: %v", err)
	case sig := <-signals:
		log.Printf("Received %s; shutting down integration-gateway...", sig)
	}

	drain, cancelDrain := context.WithTimeout(context.Background(), shutdownDrain)
	if err := srv.Shutdown(drain); err != nil {
		log.Printf("in-flight requests still running after %s; shutting down anyway", shutdownDrain)
	}
	cancelDrain()
	cancel()
	periodic.Wait()
	// Activities in flight are abandoned to their retries: another replica's
	// worker picks each up once its heartbeat lapses.
	if stopWorker != nil {
		close(stopWorker)
		<-workerDone
	}
	return runErr
}
