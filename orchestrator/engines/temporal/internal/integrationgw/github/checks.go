package github

import (
	"math"
	"slices"
	"strconv"
	"time"
)

// onComplete.waitForChecks (docs/event-triggers.md §10): what a pull
// request's checks add up to, and when a held completion stops waiting for
// them. Pure functions over plain values, so Temporal workflow code can call
// them: nothing here touches the network or the clock.

// ChecksState is body.checks.state on a published completion.
type ChecksState string

// The checks states. ChecksUnknown means the hold timed out without a single
// successful read of the PR's checks (e.g. the App lacks Checks: read or
// Commit statuses: read), so nothing is known about them.
const (
	ChecksPassing ChecksState = "passing"
	ChecksFailing ChecksState = "failing"
	ChecksPending ChecksState = "pending"
	ChecksNone    ChecksState = "none"
	ChecksClosed  ChecksState = "closed"
	ChecksUnknown ChecksState = "unknown"
)

// ChecksBody is what a completion held by waitForChecks is published with,
// as body.checks.
type ChecksBody struct {
	State ChecksState `json:"state"`
	// HeadSHA is the head commit evaluated ("" when the PR could not be read,
	// state unknown, or is gone).
	HeadSHA string `json:"headSha"`
	// Failing names the failing check runs / statuses, at most ChecksListMax.
	Failing []string `json:"failing"`
	// Pending names the check runs / statuses still running, at most ChecksListMax.
	Pending []string `json:"pending"`
}

// ChecksReading is one read of a PR's checks: its head commit's checks
// classified, or ChecksClosed when the PR is closed, merged or gone. Its
// State is never ChecksUnknown.
type ChecksReading = ChecksBody

// CheckRunInfo is one check run on a commit, as GitHub's check-runs API
// reports it.
type CheckRunInfo struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	// AppID is the GitHub App that owns the run (two apps may use one name);
	// 0 when GitHub did not say.
	AppID int64 `json:"appId,omitempty"`
	// Status is queued | in_progress | completed | waiting | requested | pending.
	Status string `json:"status"`
	// Conclusion is set once completed; "" before (null in the API).
	Conclusion string `json:"conclusion"`
}

// CommitStatusInfo is one legacy commit status (the combined-status API's
// latest per context).
type CommitStatusInfo struct {
	Context string `json:"context"`
	// State is success | pending | failure | error.
	State string `json:"state"`
}

// ChecksClassification is ClassifyChecks' result.
type ChecksClassification struct {
	// State is passing, failing, pending or none.
	State   ChecksState
	Failing []string
	Pending []string
}

const (
	// ChecksListMax caps each list in body.checks.
	ChecksListMax = 20
	// ChecksTimeoutDefaultMinutes is waitForChecks.timeoutMinutes when unset;
	// the min/max are its bounds (the CRD and the engine enforce them too).
	ChecksTimeoutDefaultMinutes = 60
	ChecksTimeoutMinMinutes     = 1
	ChecksTimeoutMaxMinutes     = 360
)

func passingConclusion(c string) bool { return c == "success" || c == "neutral" || c == "skipped" }
func failingStatus(s string) bool     { return s == "failure" || s == "error" }

// ClassifyChecks classifies a commit's check runs and statuses:
//
//   - none: there are neither;
//   - pending: any check run is not completed, or any status is pending;
//   - failing: all are done and any failed: a check run concluded anything
//     but success / neutral / skipped (failure, timed_out, cancelled,
//     action_required, startup_failure, and also stale or a conclusion
//     GitHub adds later: an unknown result is not a pass), or a status is
//     failure / error;
//   - passing: all done, none failed.
//
// A re-run supersedes the attempt it re-ran: of the check runs one app
// reports under one name, only the newest (highest id) counts. GitHub's
// filter=latest already does this; it is repeated here so a failed attempt
// can never outvote the re-run that passed. Statuses are kept per context,
// first one wins (the combined-status API lists the latest per context).
// Names are listed in first-seen order.
func ClassifyChecks(checkRuns []CheckRunInfo, statuses []CommitStatusInfo) ChecksClassification {
	// Insertion-ordered maps, so the name lists are deterministic.
	var runKeys []string
	latest := map[string]CheckRunInfo{}
	for _, run := range checkRuns {
		key := ":" + run.Name
		if run.AppID != 0 {
			key = strconv.FormatInt(run.AppID, 10) + key
		}
		seen, ok := latest[key]
		if !ok {
			runKeys = append(runKeys, key)
		}
		if !ok || run.ID > seen.ID {
			latest[key] = run
		}
	}
	var contextKeys []string
	contexts := map[string]CommitStatusInfo{}
	for _, s := range statuses {
		if _, ok := contexts[s.Context]; !ok {
			contexts[s.Context] = s
			contextKeys = append(contextKeys, s.Context)
		}
	}

	failing, pending := []string{}, []string{}
	add := func(list []string, name string) []string {
		if slices.Contains(list, name) {
			return list
		}
		return append(list, name)
	}
	for _, key := range runKeys {
		run := latest[key]
		if run.Status != "completed" {
			pending = add(pending, run.Name)
		} else if !passingConclusion(run.Conclusion) {
			failing = add(failing, run.Name)
		}
	}
	for _, key := range contextKeys {
		s := contexts[key]
		if s.State == "pending" {
			pending = add(pending, s.Context)
		} else if failingStatus(s.State) {
			failing = add(failing, s.Context)
		}
	}
	state := ChecksPassing
	switch {
	case len(latest)+len(contexts) == 0:
		state = ChecksNone
	case len(pending) > 0:
		state = ChecksPending
	case len(failing) > 0:
		state = ChecksFailing
	}
	return ChecksClassification{State: state, Failing: failing, Pending: pending}
}

func capList(list []string) []string {
	if list == nil {
		return []string{}
	}
	if len(list) > ChecksListMax {
		list = list[:ChecksListMax]
	}
	return slices.Clone(list)
}

// CapChecksBody is body.checks for a reading, its lists capped at
// ChecksListMax.
func CapChecksBody(reading ChecksReading) ChecksBody {
	return ChecksBody{
		State:   reading.State,
		HeadSHA: reading.HeadSHA,
		Failing: capList(reading.Failing),
		Pending: capList(reading.Pending),
	}
}

// ChecksTimeoutMinutes is the timeoutMinutes a hold uses: the default when
// unset (nil, NaN or infinite), floored and clamped into its bounds otherwise.
func ChecksTimeoutMinutes(raw *float64) int {
	if raw == nil || math.IsNaN(*raw) || math.IsInf(*raw, 0) {
		return ChecksTimeoutDefaultMinutes
	}
	return int(math.Min(ChecksTimeoutMaxMinutes, math.Max(ChecksTimeoutMinMinutes, math.Floor(*raw))))
}

// ChecksTiming is the clock a checks hold is judged against.
type ChecksTiming struct {
	// Elapsed is the time since the hold started.
	Elapsed time.Duration
	// SinceHead is the time since the head commit now evaluated was first
	// seen (a push mid-hold restarts it); never more than Elapsed.
	SinceHead time.Duration
	Timeout   time.Duration
	// Grace is how long zero checks is read as "CI has not registered yet"
	// rather than "this PR has no checks".
	Grace time.Duration
}

// ChecksVerdict says whether a checks hold is over, and with what (nil means
// keep waiting). reading is this poll's (nil when GitHub could not be read
// this time: a failed read never concludes anything but the timeout); last
// is the most recent successful one.
//
//   - closed / passing / failing: done, as read;
//   - none: done once the grace has passed since the hold started, and
//     since the current head was first seen, so a push mid-hold gets its own
//     grace;
//   - otherwise, at the timeout: pending with the checks still running (or
//     none when the last read still found no checks at all). With no
//     successful read at all, unknown: a hold whose every read failed knows
//     nothing about the checks, and must not claim they are still running.
func ChecksVerdict(reading, last *ChecksReading, t ChecksTiming) *ChecksBody {
	if reading != nil {
		switch reading.State {
		case ChecksClosed, ChecksPassing, ChecksFailing:
			b := CapChecksBody(*reading)
			return &b
		case ChecksNone:
			if t.SinceHead >= t.Grace {
				b := CapChecksBody(*reading)
				return &b
			}
		}
	}
	if t.Elapsed >= t.Timeout {
		seen := reading
		if seen == nil {
			seen = last
		}
		if seen == nil {
			return &ChecksBody{State: ChecksUnknown, HeadSHA: "", Failing: []string{}, Pending: []string{}}
		}
		r := *seen
		if r.State != ChecksNone {
			r.State = ChecksPending
		}
		b := CapChecksBody(r)
		return &b
	}
	return nil
}
