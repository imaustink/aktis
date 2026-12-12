package driver

// ConnectionConfig is what a Factory is given to build the driver for one
// Corpus over its Connection: the Connection's own coordinates and the
// resolved ingestion credential. Built by the corpus package from the
// Connection CR (orchestrator/controllers/core-controller/api/v1alpha2).
type ConnectionConfig struct {
	// Corpus is the Corpus being bound, for error messages.
	Corpus string
	// Connection is the Connection CR's name.
	Connection string
	// Provider is spec.provider.
	Provider string
	// SiteBaseURL is spec.site.baseURL ("" when unset). Confluence requires it
	// (checked before the factory runs); Slack uses it as the workspace URL
	// citations are built from.
	SiteBaseURL string
	// CloudID is spec.site.cloudId ("" when unset).
	CloudID string
	// AutoJoin is spec.autoJoin: an operator's decision on the CONNECTION,
	// never a default. Joining is the one write the Slack driver can perform,
	// and it is a property of the credential rather than of any one channel.
	AutoJoin bool
	// ServiceToken is the Connection's ingestion credential (its SERVICE_TOKEN
	// secretEnv entry). Never hand it to a request-path caller; the broker
	// passes it to the driver only as Credentials.Service on sync calls. The
	// Slack driver also uses it for directory (user-name) lookups, the one
	// documented exception (a caller's link is scoped for search, so live hits
	// would otherwise show raw user ids).
	ServiceToken string
	// Getenv reads process-wide deployment settings, such as the API-origin
	// overrides the e2e suite points at its in-cluster fakes
	// (ATLASSIAN_API_ORIGIN, SLACK_API_ORIGIN, GDRIVE_API_ORIGIN,
	// JAZZHR_API_ORIGIN). Process-wide rather than per-Connection because they
	// are properties of the DEPLOYMENT: an installation talks to one Atlassian
	// or another, not to both. Never nil when built by the corpus package.
	Getenv func(string) string
}

// Factory builds one provider's driver. An error refuses the binding (the
// Corpus is omitted and the reason reported), so return one rather than a
// driver pointed somewhere unintended.
type Factory func(cfg ConnectionConfig) (Driver, error)
