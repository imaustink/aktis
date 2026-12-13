// Command connection-broker holds credentials for, and talks to, the external
// systems a Connection CR names (docs/adr/0038 §3).
//
// Two jobs in one Deployment, both of which need the same third-party
// credentials and neither of which may hold cluster RBAC beyond reading its
// own Corpus/Connection CRs and their Secrets:
//
//   - Serves the HTTP API (internal/broker/server): per-user authorization
//     probes and reads for retrieval, and listing/fetch for ingestion.
//   - Hands webhooks and run-nows to each Corpus's sync workflow, which
//     corpus-sync (docs/adr/0059) runs and which reads through this API.
//
// A deliberately SEPARATE Deployment from agent-orchestrator: the broker holds
// every client's third-party credentials and makes outbound calls on their
// behalf; the orchestrator holds cluster RBAC. Keeping them in one pod would
// mean a compromise of either reached both.
//
// Replaces the TypeScript orchestrator/apps/connection-broker (removed after
// 9eebd6a3) as a drop-in: the same routes, JSON, status codes and
// environment.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/server"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/syncs"
	"github.com/aktisai/orchestrator/engines/temporal/internal/corpussync"
	"github.com/aktisai/orchestrator/engines/temporal/internal/kubeconfig"
)

// Config is the broker's environment.
type Config struct {
	Namespace  string // NAMESPACE, default "default"
	CRDGroup   string // CRD_GROUP, default "core.aktis.ai"
	CRDVersion string // CRD_VERSION, default "v1alpha2"
	Port       int    // PORT, default 8080
	// OrchestratorToken (ORCHESTRATOR_TOKEN) is required.
	OrchestratorToken string
	// SyncTokens are SYNC_TOKEN_<CORPUS>, per CORPUS, so a leaked one reaches
	// one client's subset rather than a whole workspace.
	SyncTokens map[string]string
	// WebhookSecrets are WEBHOOK_SECRET_<CONNECTION>, one per CONNECTION — a
	// provider signs per integration, not per subset (ADR 0043 §4).
	//
	// Separate from the sync tokens on purpose, and not only because the tiers
	// differ: this secret is shared with a third party, and a secret the
	// provider also holds must not also be the thing that authorizes our own
	// worker.
	WebhookSecrets map[string]string
	// TemporalAddress (TEMPORAL_ADDRESS) turns the sync hand-off on; unset
	// serves the API only.
	TemporalAddress   string
	TemporalNamespace string // TEMPORAL_NAMESPACE, default "default"
	TemporalTaskQueue string // TEMPORAL_TASK_QUEUE, default corpus-sync's
}

// ConfigFromEnv reads Config; environ is os.Environ()'s shape.
func ConfigFromEnv(getenv func(string) string, environ []string) (Config, error) {
	or := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	c := Config{
		Namespace:         or("NAMESPACE", "default"),
		CRDGroup:          or("CRD_GROUP", "core.aktis.ai"),
		CRDVersion:        or("CRD_VERSION", "v1alpha2"),
		OrchestratorToken: getenv("ORCHESTRATOR_TOKEN"),
		SyncTokens:        prefixed(environ, "SYNC_TOKEN_"),
		WebhookSecrets:    prefixed(environ, "WEBHOOK_SECRET_"),
		TemporalAddress:   getenv("TEMPORAL_ADDRESS"),
		TemporalNamespace: or("TEMPORAL_NAMESPACE", "default"),
		TemporalTaskQueue: or("TEMPORAL_TASK_QUEUE", corpussync.DefaultTaskQueue),
	}
	port, err := strconv.Atoi(or("PORT", "8080"))
	if err != nil || port <= 0 || port > 65535 {
		return c, fmt.Errorf("invalid PORT %q", getenv("PORT"))
	}
	c.Port = port
	if c.OrchestratorToken == "" {
		// Fail at startup rather than on the first request. A broker running
		// without its orchestrator token would accept nothing and look like a
		// networking problem.
		return c, errors.New("ORCHESTRATOR_TOKEN is required")
	}
	return c, nil
}

// prefixed reads <PREFIX><NAME>=value pairs, keyed by NAME lower-cased with
// underscores as dashes (SYNC_TOKEN_GLOBEX_CONFLUENCE -> globex-confluence),
// the rule corpus-sync applies to the same variables. Empty values are
// skipped.
func prefixed(environ []string, prefix string) map[string]string {
	out := map[string]string{}
	for _, kv := range environ {
		key, value, ok := strings.Cut(kv, "=")
		if !ok || value == "" || !strings.HasPrefix(key, prefix) || len(key) == len(prefix) {
			continue
		}
		out[strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(key, prefix)), "_", "-")] = value
	}
	return out
}

func main() {
	if err := run(); err != nil {
		log.Printf("connection-broker failed to start: %v", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := ConfigFromEnv(os.Getenv, os.Environ())
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	kubeConfig, err := kubeconfig.Load()
	if err != nil {
		return fmt.Errorf("load kube config: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(kubeConfig)
	if err != nil {
		return fmt.Errorf("build dynamic client: %w", err)
	}
	core, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		return fmt.Errorf("build core client: %w", err)
	}

	corpusGVR, connGVR := corpus.GVRs(cfg.CRDGroup, cfg.CRDVersion)
	registry := &corpus.CRDRegistry{
		Client:    dynamicClient,
		Namespace: cfg.Namespace,
		CorpusGVR: corpusGVR,
		ConnGVR:   connGVR,
		Secrets: func(ctx context.Context, namespace, name string) (map[string][]byte, error) {
			secret, err := core.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			return secret.Data, nil
		},
		Binder: corpus.Binder{Factories: drivers.Factories(), Getenv: os.Getenv},
		// Reported, never fatal: one malformed Corpus must not stop the broker
		// serving every other client's.
		OnError: func(name string, err error) { log.Printf("corpus %s could not be bound: %v", name, err) },
	}
	if err := registry.LoadAll(ctx); err != nil {
		return err
	}
	go func() {
		if err := registry.Watch(ctx); err != nil {
			log.Printf("corpus watch: %v", err)
		}
	}()
	log.Printf("bound %d corpus/corpora in %s", len(registry.List()), cfg.Namespace)

	handoff, err := startSync(cfg, registry)
	if err != nil {
		return err
	}

	// Both are wired whether or not this deployment indexes, as the
	// TypeScript broker did: without a hand-off a run-now is "not synced by
	// this broker" (404) and a verified webhook is acknowledged and dropped,
	// left to whatever owns ingestion.
	opts := server.Options{
		Auth:     server.AuthConfig{OrchestratorToken: cfg.OrchestratorToken, SyncTokens: cfg.SyncTokens},
		Registry: registry,
		RunSync: func(ctx context.Context, name string) (*server.SyncReport, error) {
			if handoff == nil {
				return nil, nil
			}
			return handoff.runSync(ctx, name)
		},
		Webhooks: &server.Webhooks{
			SecretFor: func(connection string) string { return cfg.WebhookSecrets[connection] },
			OnChange: func(name string, sourceIDs []string) {
				if handoff != nil {
					handoff.onChange(name, sourceIDs)
				}
			},
		},
	}

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           server.New(opts),
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		log.Printf("connection-broker listening on %d", cfg.Port)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	if handoff != nil {
		handoff.close()
	}
	return nil
}

// syncHandoff wires the hand-off to corpus-sync's workflows (docs/adr/0059).
type syncHandoff struct {
	syncs    *syncs.CorpusSyncs
	target   func(corpus string) bool
	close    func()
	runSync  func(ctx context.Context, corpus string) (*server.SyncReport, error)
	onChange func(corpus string, sourceIDs []string)
}

// startSync wires the hand-off, if this deployment indexes. The chart sets
// TEMPORAL_ADDRESS exactly when it deploys corpus-sync, so without it the
// broker serves the API only: a real arrangement (another process may own
// ingestion), said once because a broker silently indexing nothing looks
// exactly like one whose sources are empty.
func startSync(cfg Config, registry *corpus.CRDRegistry) (*syncHandoff, error) {
	if cfg.TemporalAddress == "" {
		log.Printf("TEMPORAL_ADDRESS unset — serving the API only; nothing indexes through this broker")
		return nil, nil
	}
	// Lazy: the API must not wait on Temporal, and a call made while it is
	// unreachable fails on its own (the run-now answers 502, a webhook is left
	// to the next full pass).
	c, err := client.NewLazyClient(client.Options{HostPort: cfg.TemporalAddress, Namespace: cfg.TemporalNamespace})
	if err != nil {
		return nil, fmt.Errorf("temporal client for %s: %w", cfg.TemporalAddress, err)
	}
	h := &syncHandoff{
		syncs: &syncs.CorpusSyncs{Client: c, TaskQueue: cfg.TemporalTaskQueue},
		close: c.Close,
	}
	log.Printf("handing corpus syncs to corpus-sync on Temporal %s (namespace %s, task queue %s)",
		cfg.TemporalAddress, cfg.TemporalNamespace, cfg.TemporalTaskQueue)

	// The rule corpus-sync applies (a collection, an interval, a sync token),
	// plus "bound here", so a run-now for a Corpus nobody syncs is a 404
	// rather than a loop started only to end.
	h.target = func(name string) bool {
		cr := registry.Resource(name)
		if cr == nil || registry.Get(name) == nil || corpus.CollectionOf(cr) == "" || cfg.SyncTokens[name] == "" {
			return false
		}
		_, ok := corpus.ReconcileIntervalMs(cr)
		return ok
	}

	// A run-now is the corpus's own workflow's next full pass, so it never
	// overlaps the scheduled one (docs/adr/0058, run by corpus-sync since 0059).
	h.runSync = func(ctx context.Context, name string) (*server.SyncReport, error) {
		if !h.target(name) {
			return nil, nil
		}
		result, err := h.syncs.RunNow(ctx, name)
		if err != nil {
			var failed *syncs.PassError
			if errors.As(err, &failed) {
				return nil, &server.SyncFailedError{Message: failed.Message}
			}
			// Temporal unreachable: the API keeps serving and the run-now
			// says why.
			return nil, &server.SyncFailedError{Message: "could not reach Temporal: " + err.Error()}
		}
		// The Corpus stopped being synced while the request waited.
		if result == nil {
			return nil, nil
		}
		return &server.SyncReport{Indexed: result.Indexed, Removed: result.Removed, Full: result.Full}, nil
	}

	h.onChange = func(name string, sourceIDs []string) {
		if !h.target(name) {
			return
		}
		// Acknowledged at once: a provider's delivery must be answered
		// promptly or it gets retried and eventually the endpoint disabled.
		// The signal lands in the corpus's workflow, which keeps what it
		// names until a pass has examined it — even while another pass runs.
		// Not handed over (Temporal unreachable): the next full pass, the
		// reconcile backstop, picks the change up.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := h.syncs.Notify(ctx, name, sourceIDs); err != nil {
				log.Printf("sync %s: could not hand over a webhook: %v", name, err)
			}
		}()
	}
	return h, nil
}
