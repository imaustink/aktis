package orchestrator

// SenderExpressions is an EventSource's `spec.sender` CEL expressions, as sent
// to agent-orchestrator's `/events/prefilter`.
type SenderExpressions struct {
	LoginFrom      string `json:"loginFrom"`
	IsBotFrom      string `json:"isBotFrom,omitempty"`
	RepositoryFrom string `json:"repositoryFrom,omitempty"`
	AccountIDFrom  string `json:"accountIdFrom,omitempty"`
}
