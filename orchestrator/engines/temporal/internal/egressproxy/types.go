// Package egressproxy is the aktis egress proxy (docs/adr/0065 §5): the only
// way out of an agent pod when egress enforcement is on. Each pod reaches it
// as an HTTP forward proxy with a per-run credential; the proxy allows only
// the origins the run's AgentRevision implies plus its EgressPolicies, tunnels
// destinations without auth untouched, and terminates TLS for destinations
// with auth to set the real credential, so the pod only ever holds
// placeholders.
package egressproxy

// The CRD shapes this proxy reads, decoded from unstructured objects. Only the
// fields it uses; the canonical types are core-controller's api/v1alpha2.

type secretKeySelector struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

type secretEnvVar struct {
	Name      string            `json:"name"`
	SecretRef secretKeySelector `json:"secretRef"`
}

type agentRun struct {
	Metadata objectMeta `json:"metadata"`
	Spec     struct {
		RevisionRef string         `json:"revisionRef"`
		ReadOnly    bool           `json:"readOnly"`
		SecretEnv   []secretEnvVar `json:"secretEnv"`
		Launch      *struct {
			TargetRepository string `json:"targetRepository"`
		} `json:"launch"`
		Telemetry *struct {
			OTLPEndpoint string `json:"otlpEndpoint"`
		} `json:"telemetry"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase"`
	} `json:"status"`
}

type objectMeta struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

type modelCredential struct {
	SecretKeyRef     *secretKeySelector `json:"secretKeyRef"`
	IdentityProvider string             `json:"identityProvider"`
}

type agentRevision struct {
	Metadata objectMeta `json:"metadata"`
	Spec     struct {
		Runtime struct {
			Workload *struct {
				SecretEnv []secretEnvVar `json:"secretEnv"`
			} `json:"workload"`
		} `json:"runtime"`
		Model *struct {
			ConfigRef struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"configRef"`
			Provider   string           `json:"provider"`
			Endpoint   string           `json:"endpoint"`
			Credential *modelCredential `json:"credential"`
		} `json:"model"`
		Egress struct {
			Origins       []string `json:"origins"`
			DeniedOrigins []string `json:"deniedOrigins"`
			PolicyRefs    []struct {
				Name string `json:"name"`
			} `json:"policyRefs"`
		} `json:"egress"`
	} `json:"spec"`
}

type egressGitHubApp struct {
	AppIDSecretKeyRef          secretKeySelector  `json:"appIdSecretKeyRef"`
	PrivateKeySecretKeyRef     secretKeySelector  `json:"privateKeySecretKeyRef"`
	InstallationID             string             `json:"installationId"`
	InstallationIDSecretKeyRef *secretKeySelector `json:"installationIdSecretKeyRef"`
	APIURL                     string             `json:"apiUrl"`
	ReadOnlyPermissions        map[string]string  `json:"readOnlyPermissions"`
}

type egressAuth struct {
	Header           string             `json:"header"`
	Scheme           string             `json:"scheme"`
	Prefix           string             `json:"prefix"`
	SecretKeyRef     *secretKeySelector `json:"secretKeyRef"`
	IdentityProvider string             `json:"identityProvider"`
	GitHubApp        *egressGitHubApp   `json:"githubApp"`
	ClaudeOAuth      *egressClaudeOAuth `json:"claudeOAuth"`
	// ServiceAccountToken is `{}`: a token for the run pod's ServiceAccount.
	ServiceAccountToken *struct{}              `json:"serviceAccountToken"`
	PocketIDPasskey     *egressPocketIDPasskey `json:"pocketIDPasskey"`
}

type egressDestination struct {
	Origin        string       `json:"origin"`
	Auth          *egressAuth  `json:"auth"`
	AlternateAuth []egressAuth `json:"alternateAuth"`
}

type egressPolicy struct {
	Metadata objectMeta `json:"metadata"`
	Spec     struct {
		Destinations []egressDestination `json:"destinations"`
	} `json:"spec"`
}

type identityProvider struct {
	Spec struct {
		EnvVar string `json:"envVar"`
	} `json:"spec"`
}

// sourceKind names an auth source for logs and metrics; never a value.
func (a egressAuth) sourceKind() string {
	switch {
	case a.SecretKeyRef != nil:
		return "secretKeyRef"
	case a.IdentityProvider != "":
		return "identityProvider"
	case a.GitHubApp != nil:
		return "githubApp"
	case a.ClaudeOAuth != nil:
		return "claudeOAuth"
	case a.ServiceAccountToken != nil:
		return "serviceAccountToken"
	case a.PocketIDPasskey != nil:
		return "pocketIDPasskey"
	}
	return "none"
}
