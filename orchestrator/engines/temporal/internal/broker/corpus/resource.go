package corpus

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/corpussync"
)

// Resource is a Corpus custom resource — a scoped subset of one system's
// material (ADR 0043), mirroring
// orchestrator/controllers/core-controller/api/v1alpha1/corpus_types.go.
//
// Only the fields the BROKER acts on are declared. description is the
// orchestrator's business and is deliberately absent: the broker dereferences
// credentials and must not grow opinions about who may retrieve what.
// allowedRoles is the one exception, carried for the bindings' consumers.
type Resource struct {
	Metadata struct {
		Name            string `json:"name"`
		Namespace       string `json:"namespace,omitempty"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
	} `json:"metadata"`
	Spec struct {
		ConnectionRef string   `json:"connectionRef"`
		DisplayName   string   `json:"displayName,omitempty"`
		AllowedRoles  []string `json:"allowedRoles,omitempty"`
		Scope         struct {
			Space    string `json:"space,omitempty"`
			Channel  string `json:"channel,omitempty"`
			FolderID string `json:"folderID,omitempty"`
			JobID    string `json:"jobID,omitempty"`
			Mailbox  string `json:"mailbox,omitempty"`
			All      bool   `json:"all,omitempty"`
		} `json:"scope"`
		Sync *struct {
			Mode              string `json:"mode,omitempty"`
			ReconcileInterval string `json:"reconcileInterval,omitempty"`
		} `json:"sync,omitempty"`
	} `json:"spec"`
	Status struct {
		Collection        string `json:"collection,omitempty"`
		Provider          string `json:"provider,omitempty"`
		LastReconcileTime string `json:"lastReconcileTime,omitempty"`
	} `json:"status"`
}

// Connection is a Connection custom resource — an authenticated route to one
// system (ADR 0043). One per Slack workspace, Confluence site or Drive account.
type Connection struct {
	Metadata struct {
		Name            string `json:"name"`
		Namespace       string `json:"namespace,omitempty"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
	} `json:"metadata"`
	Spec struct {
		Provider    string `json:"provider"`
		DisplayName string `json:"displayName,omitempty"`
		Site        *struct {
			BaseURL string `json:"baseURL"`
			CloudID string `json:"cloudId,omitempty"`
		} `json:"site,omitempty"`
		// AllowedScopes: nil is NO cap; a nil slice inside is no cap for that
		// unit kind; a present-but-empty slice is an empty cap.
		AllowedScopes *struct {
			Spaces    []string `json:"spaces"`
			Channels  []string `json:"channels"`
			FolderIDs []string `json:"folderIDs"`
			JobIDs    []string `json:"jobIDs"`
			Mailboxes []string `json:"mailboxes"`
		} `json:"allowedScopes,omitempty"`
		AutoJoin  bool `json:"autoJoin,omitempty"`
		SecretEnv []struct {
			Name      string `json:"name"`
			SecretRef struct {
				Name string `json:"name"`
				Key  string `json:"key"`
			} `json:"secretRef"`
		} `json:"secretEnv,omitempty"`
	} `json:"spec"`
}

// DecodeCorpus reads a Corpus from its unstructured form.
func DecodeCorpus(obj *unstructured.Unstructured) (*Resource, error) {
	var r Resource
	if err := decode(obj, &r); err != nil {
		return nil, fmt.Errorf("decode corpus %s: %w", obj.GetName(), err)
	}
	return &r, nil
}

// DecodeConnection reads a Connection from its unstructured form.
func DecodeConnection(obj *unstructured.Unstructured) (*Connection, error) {
	var c Connection
	if err := decode(obj, &c); err != nil {
		return nil, fmt.Errorf("decode connection %s: %w", obj.GetName(), err)
	}
	return &c, nil
}

func decode(obj *unstructured.Unstructured, into any) error {
	raw, err := json.Marshal(obj.Object)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, into)
}

// SecretReader reads one key from one Secret ("" when the key is absent).
// Injected so the mapping stays pure and testable.
type SecretReader func(ctx context.Context, secretName, key string) (string, error)

// ServiceTokenEnv names the secretEnv entry carrying a connection's
// ingestion credential.
//
// Fixed rather than "whichever secretEnv entry happens to be first": a
// connection may legitimately carry several secrets, and picking the wrong one
// would authenticate to the source with something that is not the ingestion
// credential and fail in a way that looks like a permissions problem.
const ServiceTokenEnv = "SERVICE_TOKEN"

// ConfigError is a Corpus the broker refuses to bind.
type ConfigError struct{ Message string }

func (e *ConfigError) Error() string { return e.Message }

func configError(format string, args ...any) error {
	return &ConfigError{Message: fmt.Sprintf(format, args...)}
}

// Binder builds bindings, wiring each Connection's provider to its driver.
type Binder struct {
	// Factories maps spec.provider to the driver factory (drivers.Factories()).
	Factories map[string]driver.Factory
	// Getenv reads deployment settings for the factories; nil means os.Getenv.
	Getenv func(string) string
}

// Bind builds the broker's binding for one Corpus over its Connection.
//
// Every failure here is a REFUSAL rather than a degraded binding. A corpus the
// broker half-understands is worse than one it declines to serve: the request
// path would answer with a driver pointed somewhere unintended, and every
// scope check downstream would pass, because they would all be evaluated
// against wherever it was pointed.
func (b Binder) Bind(ctx context.Context, corpus *Resource, conn *Connection, readSecret SecretReader) (*Binding, error) {
	name := corpus.Metadata.Name

	if corpus.Spec.ConnectionRef != conn.Metadata.Name {
		// A wiring mistake rather than a user error, and the one that would be
		// worst to serve: a driver addressed at one system with another's scope.
		return nil, configError("corpus %s references connection %s, but was given %s",
			name, corpus.Spec.ConnectionRef, conn.Metadata.Name)
	}

	serviceToken, err := resolveServiceToken(ctx, name, conn, readSecret)
	if err != nil {
		return nil, err
	}

	s := corpus.Spec.Scope
	scope := driver.Scope{Space: s.Space, Channel: s.Channel, FolderID: s.FolderID, JobID: s.JobID, Mailbox: s.Mailbox, All: s.All}
	if s.All {
		// A wildcard carries its bound to the driver: the Connection's
		// allowlist for this provider, or nil when it set none (enumerate
		// everything the credential reaches).
		scope.AllowedUnits = allowedUnitsFor(conn)
	}

	if err := assertWithinConnectionScopes(name, scope, conn); err != nil {
		return nil, err
	}

	d, err := b.driverFor(name, conn, serviceToken)
	if err != nil {
		return nil, err
	}

	roles := corpus.Spec.AllowedRoles
	if roles == nil {
		roles = []string{}
	}
	return &Binding{
		Name:         name,
		Connection:   conn.Metadata.Name,
		Driver:       d,
		Scope:        scope,
		AllowedRoles: roles,
		ServiceToken: serviceToken,
	}, nil
}

// assertWithinConnectionScopes re-checks the Connection's allowedScopes cap.
//
// The controller checks this too and degrades a Corpus that violates it. Both
// exist because they answer at different moments: admission and reconcile can
// be bypassed by a CR that predates the rule, and this is the last point
// before a credential is actually spent.
func assertWithinConnectionScopes(name string, scope driver.Scope, conn *Connection) error {
	// A wildcard is permitted by construction: it reaches exactly the
	// Connection's allowlist (carried as AllowedUnits), or everything the
	// credential reaches when no cap is set. There is no single unit to check
	// against the cap — the cap IS the enumeration bound, applied by the
	// driver.
	if scope.All {
		return nil
	}
	caps := conn.Spec.AllowedScopes
	if caps == nil {
		return nil // No cap set is not an empty cap — it permits anything.
	}

	var unit string
	var allowed []string
	switch {
	case scope.Space != "":
		unit, allowed = scope.Space, caps.Spaces
	case scope.Channel != "":
		unit, allowed = scope.Channel, caps.Channels
	case scope.FolderID != "":
		unit, allowed = scope.FolderID, caps.FolderIDs
	case scope.Mailbox != "":
		unit, allowed = scope.Mailbox, caps.Mailboxes
	default:
		unit, allowed = scope.JobID, caps.JobIDs
	}

	if len(allowed) == 0 {
		return nil
	}
	if unit != "" && slices.Contains(allowed, unit) {
		return nil
	}
	return configError("corpus %s is scoped to %s, which connection %s does not permit", name, unit, conn.Metadata.Name)
}

// allowedUnitsFor is the Connection's wildcard bound for its provider — the
// allowlist a wildcard corpus enumerates. nil when the Connection set no cap,
// which a driver reads as "everything the service credential can reach".
func allowedUnitsFor(conn *Connection) []string {
	caps := conn.Spec.AllowedScopes
	if caps == nil {
		return nil
	}
	switch conn.Spec.Provider {
	case "confluence":
		return caps.Spaces
	case "slack":
		return caps.Channels
	case "gdrive":
		return caps.FolderIDs
	case "jazzhr":
		return caps.JobIDs
	case "fastmail":
		return caps.Mailboxes
	default:
		return nil
	}
}

func (b Binder) driverFor(name string, conn *Connection, serviceToken string) (driver.Driver, error) {
	spec := conn.Spec
	cfg := driver.ConnectionConfig{
		Corpus:       name,
		Connection:   conn.Metadata.Name,
		Provider:     spec.Provider,
		AutoJoin:     spec.AutoJoin,
		ServiceToken: serviceToken,
		Getenv:       b.Getenv,
	}
	if cfg.Getenv == nil {
		cfg.Getenv = os.Getenv
	}
	if spec.Site != nil {
		cfg.SiteBaseURL, cfg.CloudID = spec.Site.BaseURL, spec.Site.CloudID
	}

	if spec.Provider == "confluence" && cfg.SiteBaseURL == "" {
		// Required by a CEL rule on the Connection, and re-checked here.
		// Admission validation covers resources created through the API
		// server; it does not cover a CR that predates the rule.
		return nil, configError("corpus %s: connection %s needs spec.site.baseURL; every citation is built from it",
			name, conn.Metadata.Name)
	}

	factory := b.Factories[spec.Provider]
	if factory == nil {
		// A provider the CRD's enum does not cover, or one added to the enum
		// ahead of its driver. Serving it with a stand-in would be worse than
		// refusing.
		return nil, configError("corpus %s: no driver implements provider %q", name, spec.Provider)
	}
	d, err := factory(cfg)
	if err != nil {
		return nil, configError("corpus %s: %s driver: %v", name, spec.Provider, err)
	}
	return d, nil
}

func resolveServiceToken(ctx context.Context, name string, conn *Connection, readSecret SecretReader) (string, error) {
	for _, entry := range conn.Spec.SecretEnv {
		if entry.Name != ServiceTokenEnv {
			continue
		}
		value, err := readSecret(ctx, entry.SecretRef.Name, entry.SecretRef.Key)
		if err != nil {
			return "", fmt.Errorf("corpus %s: read Secret %s: %w", name, entry.SecretRef.Name, err)
		}
		if value == "" {
			return "", configError("corpus %s: Secret %s/%s is missing or empty", name, entry.SecretRef.Name, entry.SecretRef.Key)
		}
		return value, nil
	}
	return "", configError("corpus %s: connection %s has no secretEnv entry named %s; ingestion has no credential to run as",
		name, conn.Metadata.Name, ServiceTokenEnv)
}

// CollectionOf is the Qdrant collection this corpus's chunks live in.
//
// Read from status rather than recomputed, so the controller stays the single
// source of truth for it. A broker that derived its own name would disagree
// with the controller the first time the naming scheme changed, and the
// disagreement would look like an empty corpus rather than like a bug.
func CollectionOf(corpus *Resource) string { return corpus.Status.Collection }

// ReconcileIntervalMs is how often this Corpus's full reconcile runs, in
// milliseconds, and false for "do not schedule".
//
// Mode none indexes nothing and exists only for the GET face. A missing
// interval on any other mode is a CR that should not have passed admission (a
// CEL rule requires it), so it is treated as unschedulable rather than
// defaulted — a default here would silently reconcile on a cadence nobody
// chose. Parsed exactly as corpus-sync parses it.
func ReconcileIntervalMs(corpus *Resource) (int64, bool) {
	sync := corpus.Spec.Sync
	if sync == nil || sync.Mode == "none" {
		return 0, false
	}
	return corpussync.ParseDurationMs(sync.ReconcileInterval)
}
