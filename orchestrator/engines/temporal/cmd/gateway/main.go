package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/qdrant/go-client/qdrant"
	"k8s.io/client-go/dynamic"

	"github.com/aktisai/orchestrator/engines/temporal/internal/attachments"
	"github.com/aktisai/orchestrator/engines/temporal/internal/callertools"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/gateway"
	"github.com/aktisai/orchestrator/engines/temporal/internal/kubeconfig"
	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
	"github.com/aktisai/orchestrator/engines/temporal/internal/rbac"
	"github.com/aktisai/orchestrator/engines/temporal/internal/telemetry"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal"
)

func main() {
	if os.Getenv("GIN_MODE") == "" {
		gin.SetMode(gin.ReleaseMode)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracing := telemetry.Setup(ctx, "temporal-engine-gateway")
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(sctx)
	}()

	cfg := temporal.ConfigFromEnv()
	listenAddr := os.Getenv("GATEWAY_ADDR")
	if listenAddr == "" {
		listenAddr = ":8080"
	}

	c, err := temporal.NewClient(cfg)
	if err != nil {
		log.Fatalf("dial temporal at %s: %v", cfg.Address, err)
	}
	defer c.Close()

	// Tool-Job callbacks land on their own listener so it can stay
	// cluster-internal while the chat facade is exposed.
	if secret := os.Getenv("AGENT_CALLBACK_SECRET"); secret != "" {
		callbackAddr := os.Getenv("CALLBACK_ADDR")
		if callbackAddr == "" {
			callbackAddr = ":8081"
		}
		// Runs launched before per-run callback keys hold the master key;
		// accept it only when asked to, for the upgrade (off unless "true").
		acceptMaster := os.Getenv("CALLBACK_ACCEPT_MASTER_KEY") == "true"
		callback := gateway.NewCallbackServer(c, secret).WithMasterKeyFallback(acceptMaster)
		if acceptMaster {
			log.Printf("callback bridge also accepts master-key signatures (CALLBACK_ACCEPT_MASTER_KEY); turn this off once runs launched before the upgrade have finished")
		}
		go func() {
			log.Printf("callback bridge listening on %s", callbackAddr)
			if err := http.ListenAndServe(callbackAddr, callback.Handler()); err != nil {
				log.Fatalf("callback bridge exited: %v", err)
			}
		}()
	} else {
		log.Printf("AGENT_CALLBACK_SECRET not set; callback bridge disabled")
	}

	// Identity: static token map (dev-grade, like upstream's default).
	// AGENT_DEFAULT_SUBJECT/_ROLES give tokenless callers an identity —
	// leave unset to fail closed to no capabilities.
	var fallback *rbac.Identity
	if subject := os.Getenv("AGENT_DEFAULT_SUBJECT"); subject != "" {
		fallback = &rbac.Identity{Subject: subject}
		if roles := os.Getenv("AGENT_DEFAULT_ROLES"); roles != "" {
			fallback.Roles = strings.Split(roles, ",")
		}
	}
	resolver, err := rbac.NewStaticResolver(os.Getenv("STATIC_IDENTITIES"), fallback)
	if err != nil {
		log.Fatalf("build identity resolver: %v", err)
	}

	opts := []gateway.Option{}

	// EventTrigger matching for direct callers that POST an `event` envelope
	// to /invoke (ADR 0048). Optional: agent-orchestrator matches events
	// itself and forwards resolved turns, which need no table here, and a
	// chat-only deployment or local dev with no cluster needs none of this.
	// Without it an envelope is refused (503), never silently ignored.
	if os.Getenv("EVENT_TRIGGERS") != "false" {
		if triggers, err := startEventTriggerWatch(ctx); err != nil {
			log.Printf("event triggers disabled (%v); /invoke will refuse event envelopes", err)
		} else {
			opts = append(opts, gateway.WithEventTriggers(triggers))
		}
	}

	// The shared secret with integration-gateway. Unset is a supported (and
	// loudly announced) weaker mode, so that upgrading a deployment does not
	// silently break it.
	senderSecret := os.Getenv("GATEWAY_SENDER_ASSERTION_SECRET")
	rbac.WarnIfSenderAssertionUnset(senderSecret)
	opts = append(opts, gateway.WithSenderAssertionSecret(senderSecret))

	// Caller-supplied tools (ADR 0035). Optional: without a store, a caller
	// sending more tools than the planner budget gets truncation instead of
	// relevance ranking — and a caller sending few (the common case) is
	// unaffected either way, since the store is not consulted at all below the
	// top-K threshold.
	if store, collection, err := startCallerToolStore(ctx); err != nil {
		log.Printf("caller-tool ranking disabled (%v); large tool arrays will be truncated", err)
	} else {
		opts = append(opts, gateway.WithCallerTools(store, callerToolTopK()))
		go ensurePruneSchedule(ctx, c.ScheduleClient(), cfg.TaskQueue, collection)
	}

	// Image attachments (package attachments). Off without IMAGE_S3_BUCKET: a
	// turn carrying a data: image is then refused with a clear 400.
	if s3cfg, ok := attachments.S3ConfigFromEnv(); ok {
		store, err := attachments.NewS3Store(ctx, s3cfg)
		if err != nil {
			log.Fatalf("image attachment store: %v", err)
		}
		opts = append(opts, gateway.WithAttachments(store, store.KeyPrefix()))
		log.Printf("image attachments enabled: bucket=%s prefix=%s", s3cfg.Bucket, s3cfg.Prefix)
	}

	server := gateway.NewServer(c, cfg.TaskQueue, resolver, opts...)
	log.Printf("gateway listening on %s: temporal=%s namespace=%s taskQueue=%s",
		listenAddr, cfg.Address, cfg.Namespace, cfg.TaskQueue)
	if err := http.ListenAndServe(listenAddr, server.Handler()); err != nil {
		log.Fatalf("gateway exited: %v", err)
	}
}

// startEventTriggerWatch brings up the EventTrigger table and returns once
// its initial list has been indexed, so the first /invoke after startup
// matches against a populated table rather than racing it.
func startEventTriggerWatch(ctx context.Context) (*catalog.EventTriggerRegistry, error) {
	kubeConfig, err := kubeconfig.Load()
	if err != nil {
		return nil, fmt.Errorf("load kube config: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(kubeConfig)
	if err != nil {
		return nil, fmt.Errorf("build dynamic client: %w", err)
	}

	namespace := os.Getenv("CATALOG_NAMESPACE")
	if namespace == "" {
		namespace = "controller-agent"
	}

	triggers := catalog.NewEventTriggerRegistry()
	ready := make(chan error, 1)
	go func() {
		ready <- catalog.RunEventTriggerWatch(ctx, dynamicClient, namespace, triggers)
	}()

	// RunEventTriggerWatch blocks for the life of the process, so "ready" is
	// the absence of an early error rather than a return. A watch that cannot
	// even establish fails fast here instead of quietly never matching.
	select {
	case err := <-ready:
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("event trigger watch exited immediately")
	case <-time.After(triggerWatchStartupGrace):
		return triggers, nil
	}
}

// triggerWatchStartupGrace is how long to let the informer's initial list
// land before serving. Long enough to cover the cache-sync poll period, short
// enough that a cluster-less dev run is not held up.
const triggerWatchStartupGrace = 2 * time.Second

const (
	// callerToolRetention is how long an unused definition survives. Qdrant has
	// no TTL, so without pruning the collection accumulates every definition
	// any caller ever sent, including every intermediate edit of a schema.
	callerToolRetention = 30 * 24 * time.Hour
	// callerToolPruneInterval is deliberately slow: this reclaims disk, not
	// correctness, and an over-eager sweep would only force re-embedding of
	// definitions still in occasional use.
	callerToolPruneInterval = 6 * time.Hour
)

func callerToolTopK() int {
	if raw := os.Getenv("AGENT_CALLER_TOOL_TOP_K"); raw != "" {
		if k, err := strconv.Atoi(raw); err == nil && k > 0 {
			return k
		}
		log.Printf("ignoring invalid AGENT_CALLER_TOOL_TOP_K=%q", raw)
	}
	return 0 // let the server's own default stand
}

// startCallerToolStore opens the caller-tool collection and returns it and
// its name.
//
// Its OWN collection, never the catalog's: a caller's ephemeral, unauthorized
// definitions must not enter another caller's candidate set, the no-match
// fallback's catalog sweep, or a sub-agent's revision tool resolution.
func startCallerToolStore(ctx context.Context) (*callertools.QdrantStore, string, error) {
	qdrantHost := os.Getenv("QDRANT_HOST")
	apiKey := os.Getenv("OPENAI_API_KEY")
	if qdrantHost == "" || apiKey == "" {
		return nil, "", fmt.Errorf("QDRANT_HOST and OPENAI_API_KEY are both required")
	}
	port := 6334
	if raw := os.Getenv("QDRANT_PORT"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return nil, "", fmt.Errorf("invalid QDRANT_PORT: %w", err)
		}
		port = parsed
	}

	client, err := qdrant.NewClient(&qdrant.Config{Host: qdrantHost, Port: port})
	if err != nil {
		return nil, "", fmt.Errorf("dial qdrant at %s:%d: %w", qdrantHost, port, err)
	}
	collection := os.Getenv("AGENT_QDRANT_CALLER_TOOL_COLLECTION")
	if collection == "" {
		collection = os.Getenv("QDRANT_COLLECTION_PREFIX") + "caller_tools"
	}
	embedder := llm.NewEmbedder(
		getenv("OPENAI_BASE_URL", "https://api.openai.com/v1"),
		apiKey,
		getenv("OPENAI_EMBED_MODEL", llm.DefaultEmbedModel),
	)
	store := callertools.NewQdrantStore(client, collection, embedder, llm.DefaultEmbedDims)
	if err := store.EnsureCollection(ctx); err != nil {
		_ = client.Close()
		return nil, "", err
	}
	log.Printf("caller-tool store enabled: qdrant=%s:%d collection=%s", qdrantHost, port, collection)

	return store, collection, nil
}

// ensurePruneSchedule keeps the one Temporal Schedule that prunes the
// collection (docs/adr/0058 §4), instead of a ticker in every replica. The
// worker runs the passes; it has the same Qdrant settings. Retried until it
// succeeds or the process ends -- Temporal may take a while to come up on a
// fresh install, and giving up would leave nothing pruning until a restart.
// A failure only means stale definitions live longer, so it is logged, not
// fatal.
func ensurePruneSchedule(ctx context.Context, schedules gateway.ScheduleClient, taskQueue, collection string) {
	delay := time.Second
	for attempt := 1; ; attempt++ {
		err := gateway.EnsureCallerToolPruneSchedule(ctx, schedules, taskQueue, collection, callerToolPruneInterval, callerToolRetention)
		if err == nil {
			log.Printf("caller-tool prune schedule %s: every %s, retention %s",
				gateway.CallerToolPruneScheduleID(taskQueue, collection), callerToolPruneInterval, callerToolRetention)
			return
		}
		if ctx.Err() != nil {
			return
		}
		// Loud at first, then once every ten tries so a long outage does not
		// flood the log.
		if attempt <= 8 || attempt%10 == 0 {
			log.Printf("caller-tool prune schedule not set up yet (attempt %d, retrying); unused definitions are not pruned meanwhile: %v", attempt, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, time.Minute)
	}
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
