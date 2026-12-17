package messaging

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// RunKind separates the keys of the two kinds of run that sign callbacks, so
// a key minted for one can never verify on the other's routes even if a tool
// job and an agent run ever shared an ID.
type RunKind string

const (
	// AgentRunKey keys an AgentRun: its pod signs <callback>/up and /down.
	AgentRunKey RunKind = "agentrun"
	// ToolRunKey keys a ToolRun: its pod signs tool events to <callback>.
	ToolRunKey RunKind = "toolrun"
)

// runKeyDomain versions the derivation; change it to retire every run key.
const runKeyDomain = "aktis.callback-key.v1"

// DeriveRunKey returns the callback key for one run: hex(HMAC-SHA256(master,
// identity)), where identity is the run's kind, workflow ID and run (job) ID,
// the same values its callback URL <base>/callback/<workflowID>/<runID>
// carries. The engine writes this key into a Secret for the run's pod
// (AKTIS_CALLBACK_SECRET); the gateway derives it again from the request path
// and verifies with it. The master key itself never reaches a run's pod, and
// a pod's key verifies only requests for its own run.
//
// The workflow ID is length-prefixed, so no choice of IDs can make two
// different (workflowID, runID) pairs encode to the same identity.
//
// Empty master, workflowID or runID yields "", which Verify rejects.
func DeriveRunKey(master string, kind RunKind, workflowID, runID string) string {
	if master == "" || kind == "" || workflowID == "" || runID == "" {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(master))
	mac.Write([]byte(runKeyDomain + "\x00" + string(kind) + "\x00" +
		strconv.Itoa(len(workflowID)) + ":" + workflowID + "\x00" + runID))
	return hex.EncodeToString(mac.Sum(nil))
}

// IssueRunKey is the key a launcher writes into a run's callback Secret:
// DeriveRunKey, or, while issueMaster is set, the master key itself.
//
// issueMaster is for the upgrade from a release before per-run keys. Helm
// rolls the worker and the gateway together, so a new worker can hand out
// run keys while old gateway pods (master key only) still serve /callback,
// and those runs fail with 401. Upgrade once with the worker still issuing
// the master key (the new gateway accepts both while its master-key fallback
// is on), then switch it off. Empty master, workflowID or runID yields "".
func IssueRunKey(master string, issueMaster bool, kind RunKind, workflowID, runID string) string {
	if issueMaster {
		if workflowID == "" || runID == "" {
			return ""
		}
		return master
	}
	return DeriveRunKey(master, kind, workflowID, runID)
}
