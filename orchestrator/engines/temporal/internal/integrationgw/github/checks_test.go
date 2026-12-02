package github

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func run(id int64, name, status string, conclusion string, appID int64) CheckRunInfo {
	return CheckRunInfo{ID: id, Name: name, AppID: appID, Status: status, Conclusion: conclusion}
}

func done(id int64, name, conclusion string) CheckRunInfo {
	return run(id, name, "completed", conclusion, 15368)
}

func status(context, state string) CommitStatusInfo {
	return CommitStatusInfo{Context: context, State: state}
}

func classified(state ChecksState, failing, pending []string) ChecksClassification {
	if failing == nil {
		failing = []string{}
	}
	if pending == nil {
		pending = []string{}
	}
	return ChecksClassification{State: state, Failing: failing, Pending: pending}
}

func TestClassifyChecks(t *testing.T) {
	t.Run("none: no check runs and no statuses", func(t *testing.T) {
		assert.Equal(t, classified(ChecksNone, nil, nil), ClassifyChecks(nil, nil))
	})

	t.Run("passing: every check run succeeded, was neutral or skipped, and every status succeeded", func(t *testing.T) {
		got := ClassifyChecks([]CheckRunInfo{done(1, "build", "success"), done(2, "lint", "neutral"), done(3, "deploy", "skipped")}, []CommitStatusInfo{status("ci/legacy", "success")})
		assert.Equal(t, classified(ChecksPassing, nil, nil), got)
	})

	for _, conclusion := range []string{"failure", "timed_out", "cancelled", "action_required", "startup_failure", "stale", ""} {
		t.Run("failing: a check run concluded "+conclusion, func(t *testing.T) {
			got := ClassifyChecks([]CheckRunInfo{done(1, "build", "success"), done(2, "test", conclusion)}, nil)
			assert.Equal(t, classified(ChecksFailing, []string{"test"}, nil), got)
		})
	}

	for _, state := range []string{"failure", "error"} {
		t.Run("failing: a commit status is "+state, func(t *testing.T) {
			got := ClassifyChecks([]CheckRunInfo{done(1, "build", "success")}, []CommitStatusInfo{status("ci/jenkins", state)})
			assert.Equal(t, classified(ChecksFailing, []string{"ci/jenkins"}, nil), got)
		})
	}

	for _, s := range []string{"queued", "in_progress", "waiting", "requested", "pending"} {
		t.Run("pending: a check run is "+s+", even when another already failed", func(t *testing.T) {
			got := ClassifyChecks([]CheckRunInfo{done(1, "lint", "failure"), run(2, "test", s, "", 15368)}, nil)
			assert.Equal(t, classified(ChecksPending, []string{"lint"}, []string{"test"}), got)
		})
	}

	t.Run("pending: a commit status is pending, though every check run is done", func(t *testing.T) {
		got := ClassifyChecks([]CheckRunInfo{done(1, "build", "success")}, []CommitStatusInfo{status("ci/legacy", "pending")})
		assert.Equal(t, classified(ChecksPending, nil, []string{"ci/legacy"}), got)
	})

	t.Run("a re-run that succeeded supersedes the failed attempt of the same check (newest id wins, in any order)", func(t *testing.T) {
		assert.Equal(t, classified(ChecksPassing, nil, nil), ClassifyChecks([]CheckRunInfo{done(20, "test", "success"), done(10, "test", "failure")}, nil))
		assert.Equal(t, classified(ChecksPassing, nil, nil), ClassifyChecks([]CheckRunInfo{done(10, "test", "failure"), done(20, "test", "success")}, nil))
		// A re-run still going: pending, not the old failure.
		assert.Equal(t, classified(ChecksPending, nil, []string{"test"}), ClassifyChecks([]CheckRunInfo{done(10, "test", "failure"), run(20, "test", "in_progress", "", 15368)}, nil))
	})

	t.Run("two apps' checks with one name are kept apart", func(t *testing.T) {
		got := ClassifyChecks([]CheckRunInfo{run(20, "ci", "completed", "success", 1), run(10, "ci", "completed", "failure", 2)}, nil)
		assert.Equal(t, classified(ChecksFailing, []string{"ci"}, nil), got)
	})

	t.Run("a run with no app is kept apart from one with an app", func(t *testing.T) {
		got := ClassifyChecks([]CheckRunInfo{run(20, "ci", "completed", "success", 1), run(10, "ci", "completed", "failure", 0)}, nil)
		assert.Equal(t, classified(ChecksFailing, []string{"ci"}, nil), got)
	})

	t.Run("mixes check runs and statuses: both count, the first status per context wins", func(t *testing.T) {
		got := ClassifyChecks(
			[]CheckRunInfo{done(1, "build", "success"), done(2, "test", "failure")},
			[]CommitStatusInfo{status("ci/jenkins", "success"), status("ci/jenkins", "failure"), status("coverage", "error")},
		)
		assert.Equal(t, classified(ChecksFailing, []string{"test", "coverage"}, nil), got)
	})

	t.Run("lists names in first-seen order, deterministically", func(t *testing.T) {
		var runs []CheckRunInfo
		for i := range 30 {
			runs = append(runs, done(int64(i+1), fmt.Sprintf("job-%02d", i), "failure"))
		}
		for range 5 {
			got := ClassifyChecks(runs, nil)
			assert.Equal(t, "job-00", got.Failing[0])
			assert.Equal(t, "job-29", got.Failing[29])
		}
	})
}

func TestChecksVerdict(t *testing.T) {
	sha := strings.Repeat("a", 40)
	reading := func(state ChecksState, mod func(*ChecksReading)) *ChecksReading {
		r := &ChecksReading{State: state, HeadSHA: sha, Failing: []string{}, Pending: []string{}}
		if mod != nil {
			mod(r)
		}
		return r
	}
	const minute = time.Minute
	at := func(elapsed time.Duration, sinceHead ...time.Duration) ChecksTiming {
		t := ChecksTiming{Elapsed: elapsed, SinceHead: elapsed, Timeout: 60 * minute, Grace: 3 * minute}
		if len(sinceHead) > 0 {
			t.SinceHead = sinceHead[0]
		}
		return t
	}

	for _, state := range []ChecksState{ChecksPassing, ChecksFailing, ChecksClosed} {
		t.Run(string(state)+" ends the hold at once", func(t *testing.T) {
			r := reading(state, func(r *ChecksReading) {
				if state == ChecksFailing {
					r.Failing = []string{"test"}
				}
			})
			assert.Equal(t, r, ChecksVerdict(r, r, at(0)))
		})
	}

	t.Run("pending keeps waiting until the timeout, then publishes pending with the checks still running", func(t *testing.T) {
		r := reading(ChecksPending, func(r *ChecksReading) { r.Pending = []string{"test"}; r.Failing = []string{"lint"} })
		assert.Nil(t, ChecksVerdict(r, r, at(59*minute)))
		assert.Equal(t, &ChecksBody{State: ChecksPending, HeadSHA: sha, Failing: []string{"lint"}, Pending: []string{"test"}}, ChecksVerdict(r, r, at(60*minute)))
	})

	t.Run("none waits out the grace (CI may not have registered yet), then concludes none", func(t *testing.T) {
		r := reading(ChecksNone, nil)
		assert.Nil(t, ChecksVerdict(r, r, at(2*minute)))
		assert.Equal(t, r, ChecksVerdict(r, r, at(3*minute)))
	})

	t.Run("a head that changed mid-hold gets its own grace", func(t *testing.T) {
		r := reading(ChecksNone, func(r *ChecksReading) { r.HeadSHA = strings.Repeat("b", 40) })
		assert.Nil(t, ChecksVerdict(r, r, at(20*minute, minute)))
		assert.Equal(t, r, ChecksVerdict(r, r, at(23*minute, 3*minute)))
	})

	t.Run("evaluates the head it read: the new head's result is reported, with its sha", func(t *testing.T) {
		newHead := reading(ChecksPassing, func(r *ChecksReading) { r.HeadSHA = strings.Repeat("c", 40) })
		old := reading(ChecksFailing, func(r *ChecksReading) { r.Failing = []string{"test"} })
		assert.Equal(t, newHead, ChecksVerdict(newHead, old, at(5*minute)))
	})

	t.Run("a failed read never concludes anything before the timeout, however stale the last one", func(t *testing.T) {
		assert.Nil(t, ChecksVerdict(nil, reading(ChecksNone, nil), at(30*minute)))
		assert.Nil(t, ChecksVerdict(nil, nil, at(30*minute)))
	})

	t.Run("at the timeout without a fresh read: the last read (none stays none)", func(t *testing.T) {
		p := reading(ChecksPending, func(r *ChecksReading) { r.Pending = []string{"test"} })
		assert.Equal(t, p, ChecksVerdict(nil, p, at(60*minute)))
		assert.Equal(t, reading(ChecksNone, nil), ChecksVerdict(nil, reading(ChecksNone, nil), at(60*minute)))
	})

	t.Run("at the timeout with no successful read at all: unknown, never pending", func(t *testing.T) {
		assert.Equal(t, &ChecksBody{State: ChecksUnknown, HeadSHA: "", Failing: []string{}, Pending: []string{}}, ChecksVerdict(nil, nil, at(60*minute)))
		assert.Equal(t, ChecksUnknown, ChecksVerdict(nil, nil, at(90*minute)).State)
		assert.Nil(t, ChecksVerdict(nil, nil, at(60*minute-time.Millisecond)))
	})

	t.Run("caps each list at 20 names, without mutating the reading", func(t *testing.T) {
		names := make([]string, 30)
		for i := range names {
			names[i] = fmt.Sprintf("check-%d", i)
		}
		r := reading(ChecksFailing, func(r *ChecksReading) { r.Failing = names })
		got := ChecksVerdict(r, nil, at(0))
		assert.Len(t, got.Failing, ChecksListMax)
		assert.Equal(t, "check-0", got.Failing[0])
		assert.Len(t, r.Failing, 30)
	})
}

func TestChecksTimeoutMinutes(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	assert.Equal(t, 60, ChecksTimeoutMinutes(nil))
	assert.Equal(t, 15, ChecksTimeoutMinutes(f(15)))
	assert.Equal(t, 15, ChecksTimeoutMinutes(f(15.9)))
	assert.Equal(t, 1, ChecksTimeoutMinutes(f(0)))
	assert.Equal(t, 360, ChecksTimeoutMinutes(f(1000)))
	assert.Equal(t, 60, ChecksTimeoutMinutes(f(math.NaN())))
	assert.Equal(t, 60, ChecksTimeoutMinutes(f(math.Inf(1))))
}
