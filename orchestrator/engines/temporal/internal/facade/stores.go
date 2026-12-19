package facade

import (
	"github.com/aktisai/orchestrator/engines/temporal/internal/callertools"
)

// ── /invoke poll answers ───────────────────────────────────────────────────

// InvocationRecord is one /invoke turn as a caller polls it. The JSON keys
// are the contract integration-gateway reads.
type InvocationRecord struct {
	ID     string `json:"id"`
	Status string `json:"status"` // pending | succeeded | failed
	// Result is the turn's answer; "" for a target.none turn.
	Result *string `json:"result,omitempty"`
	Error  string  `json:"error,omitempty"`
	// RemoteControlURL is the delegated agent's live Remote Control session,
	// the most recent one seen.
	RemoteControlURL string `json:"remoteControlUrl,omitempty"`
	// PendingToolCalls: the turn is asking the CALLER to run these
	// (docs/adr/0035); such a record has no result.
	PendingToolCalls []callertools.PendingCall `json:"pendingToolCalls,omitempty"`
	// Outcome is a forced agentRef run's structured outcome (docs/adr/0052 §2),
	// already accepted by CheckOutcome.
	Outcome map[string]any `json:"outcome,omitempty"`
	// IdentityLinkPending / IdentityLink: Result is a "link your account"
	// prompt; integration-gateway posts it, waits for the link and
	// re-submits the event. Dropping them here ended a webhook run at the
	// prompt with nothing resuming it.
	IdentityLinkPending bool          `json:"identityLinkPending,omitempty"`
	IdentityLink        *IdentityLink `json:"identityLink,omitempty"`
}
