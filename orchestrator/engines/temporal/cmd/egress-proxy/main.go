// Command egress-proxy is the aktis egress proxy (docs/adr/0065 §5,
// internal/egressproxy): the only way out of an agent pod when egress
// enforcement is on. An HTTP forward proxy (CONNECT and plain http) on
// PROXY_ADDR, with /metrics, /healthz and /readyz on ADMIN_ADDR.
//
// Environment:
//
//	POD_NAMESPACE         the proxy's namespace (CA Secret/ConfigMap live here)
//	WATCH_NAMESPACE       where agent runs live; default POD_NAMESPACE
//	EGRESS_PROXY_KEY      HMAC key for run credentials (>= 32 bytes; from a Secret)
//	CA_SECRET             CA keypair Secret; generated on first start (default aktis-egress-ca)
//	CA_CONFIGMAP          published CA ConfigMap (default aktis-egress-ca)
//	SYSTEM_ROOTS_FILE     system roots for bundle.crt (default /etc/ssl/certs/ca-certificates.crt)
//	UPSTREAM_CA_FILE      extra roots to trust upstream (optional)
//	CLUSTER_CA_FILE       the API server's CA, for auth.serviceAccountToken
//	                      (default: the CA of the proxy's own cluster connection)
//	VERIFY_SOURCE_IP      "false" to skip the pod-IP check (default true)
//	SECRET_CACHE_TTL      how long a read Secret is reused (default 30s)
//	PROXY_ADDR            default :3128
//	ADMIN_ADDR            default :9090
//	CLAUDE_CREDENTIAL_URL the integration gateway's /claude-auth/api/credential, for
//	                      linked claudeOAuth logins (default: the URL in the run's grant)
//	POD_NAME              this replica, in a claudeOAuth Secret's refresh lease (default: hostname)
package main

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/aktisai/orchestrator/engines/temporal/internal/egressproxy"
	"github.com/aktisai/orchestrator/engines/temporal/internal/kubeconfig"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("component", "egress-proxy")
	if err := run(log); err != nil {
		log.Error("egress proxy failed", "error", err.Error())
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	podNS := os.Getenv("POD_NAMESPACE")
	if podNS == "" {
		return errors.New("POD_NAMESPACE is required")
	}
	watchNS := env("WATCH_NAMESPACE", podNS)
	key := []byte(os.Getenv("EGRESS_PROXY_KEY"))
	if len(key) < 32 {
		return errors.New("EGRESS_PROXY_KEY must be at least 32 bytes")
	}
	ttl, err := time.ParseDuration(env("SECRET_CACHE_TTL", "30s"))
	if err != nil {
		return err
	}

	cfg, err := kubeconfig.Load()
	if err != nil {
		return err
	}
	core, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	roots, err := os.ReadFile(env("SYSTEM_ROOTS_FILE", "/etc/ssl/certs/ca-certificates.crt"))
	if err != nil {
		return err
	}
	ca, err := egressproxy.EnsureCA(ctx, core, podNS, env("CA_SECRET", "aktis-egress-ca"), env("CA_CONFIGMAP", "aktis-egress-ca"), roots)
	if err != nil {
		return err
	}

	var upstreamRoots *x509.CertPool
	if f := os.Getenv("UPSTREAM_CA_FILE"); f != "" {
		extra, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		if upstreamRoots, err = x509.SystemCertPool(); err != nil {
			upstreamRoots = x509.NewCertPool()
		}
		upstreamRoots.AppendCertsFromPEM(extra)
	}

	// The cluster CA, for destinations with auth.serviceAccountToken (the API
	// server): CLUSTER_CA_FILE, else the CA of the proxy's own connection to
	// the cluster (in-cluster: its ServiceAccount's ca.crt).
	var clusterCA []byte
	switch f := os.Getenv("CLUSTER_CA_FILE"); {
	case f != "":
		clusterCA, err = os.ReadFile(f)
	case len(cfg.CAData) > 0:
		clusterCA = cfg.CAData
	case cfg.CAFile != "":
		clusterCA, err = os.ReadFile(cfg.CAFile)
	}
	if err != nil {
		return err
	}
	var clusterRoots *x509.CertPool
	if len(clusterCA) > 0 {
		clusterRoots = x509.NewCertPool()
		if !clusterRoots.AppendCertsFromPEM(clusterCA) {
			return errors.New("cluster CA: no certificates in PEM")
		}
	} else {
		log.Warn("no cluster CA: destinations with auth.serviceAccountToken will be refused")
	}

	metrics := egressproxy.NewMetrics()
	var ready atomic.Bool
	admin := http.NewServeMux()
	admin.Handle("/metrics", metrics)
	admin.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	admin.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "informers not synced", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	adminSrv := &http.Server{Addr: env("ADMIN_ADDR", ":9090"), Handler: admin, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("admin server", "error", err.Error())
		}
	}()

	store := egressproxy.NewK8sStore(dyn, core, watchNS, ttl)
	if err := store.Start(ctx); err != nil {
		return err
	}
	ready.Store(true)

	holder := os.Getenv("POD_NAME")
	if holder == "" {
		holder, _ = os.Hostname()
	}
	proxy := egressproxy.NewServer(egressproxy.Config{
		Namespace:           watchNS,
		Key:                 key,
		VerifySourceIP:      os.Getenv("VERIFY_SOURCE_IP") != "false",
		UpstreamRoots:       upstreamRoots,
		ClusterRoots:        clusterRoots,
		ClaudeCredentialURL: os.Getenv("CLAUDE_CREDENTIAL_URL"),
		Holder:              holder,
	}, store, ca, metrics, log, &http.Client{Timeout: 30 * time.Second})
	srv := &http.Server{
		Addr:              env("PROXY_ADDR", ":3128"),
		Handler:           proxy,
		ReadHeaderTimeout: 30 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
		_ = adminSrv.Shutdown(shutdown)
	}()
	log.Info("egress proxy listening", "addr", srv.Addr, "namespace", watchNS)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
