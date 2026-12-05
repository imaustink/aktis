package sessionpage

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// A session's page is one long-lived workflow on integration-gateway's
// worker (docs/adr/0064 §2): the workflow's state is the page. It is created
// by signal-with-start, read with a query, appended to with an update and
// completed with a signal. It ends itself after PageIdleTimeout without a
// write, which is when a page link stops working.

// Workflow, signal, update and query names. Part of the durable contract:
// running pages replay against them.
const (
	PageWorkflow       = "SessionPage"
	TouchSignal        = "session-page-touch"
	CompleteTurnSignal = "session-page-complete-turn"
	AddTurnUpdate      = "session-page-add-turn"
	PageQuery          = "session-page"
)

var (
	// PageIdleTimeout is how long a page lives without a write. The same 30
	// days the Redis store's TTL gave it.
	PageIdleTimeout = 30 * 24 * time.Hour
	// pageContinueAsNewTurns bounds one run's history: every turn is an
	// update and a signal.
	pageContinueAsNewTurns = 200
)

const (
	// MaxTurns is how many turns a page keeps; older ones are dropped (and
	// counted in Entry.FirstTurn), so the page's state -- carried across
	// continue-as-new and returned by every query -- stays well under
	// Temporal's payload limits.
	MaxTurns = 50
	// MaxFieldBytes bounds each stored request, result and error, for the
	// same reason. Longer text is cut, with a marker; the full result is in
	// the issue comment.
	MaxFieldBytes = 8 << 10
)

// PageInput starts (or continues) a page.
type PageInput struct {
	SessionID string
	Issue     IssueRef
	// Secret is the random half of the page's token (see Token).
	Secret string
	// Turns and FirstTurn carry a page across continue-as-new.
	Turns     []Turn
	FirstTurn int
}

// PageState is what the page query answers.
type PageState struct {
	SessionID string
	Issue     IssueRef
	Secret    string
	Turns     []Turn
	FirstTurn int
}

// AddTurnRequest appends a pending turn.
type AddTurnRequest struct {
	Request string
}

// AddTurnResult is the page after a turn was appended, and that turn's
// absolute index.
type AddTurnResult struct {
	State     PageState
	TurnIndex int
}

// CompleteTurnRequest records a turn's outcome. TurnIndex is absolute (it
// counts dropped turns).
type CompleteTurnRequest struct {
	TurnIndex int
	Outcome   Outcome
}

// RegisterWorkflow registers the page workflow on w.
func RegisterWorkflow(w interface {
	RegisterWorkflowWithOptions(any, workflow.RegisterOptions)
}) {
	w.RegisterWorkflowWithOptions(Page, workflow.RegisterOptions{Name: PageWorkflow})
}

// Page is a session page's workflow.
func Page(ctx workflow.Context, in PageInput) error {
	if in.SessionID == "" || in.Secret == "" {
		return temporal.NewNonRetryableApplicationError("a session page needs a session id and a secret", "bad_input", nil)
	}
	p := &PageState{SessionID: in.SessionID, Issue: in.Issue, Secret: in.Secret, Turns: in.Turns, FirstTurn: in.FirstTurn}
	if p.Turns == nil {
		p.Turns = []Turn{}
	}
	writes := 0
	turnsThisRun := 0

	if err := workflow.SetQueryHandler(ctx, PageQuery, func() (PageState, error) {
		return p.copy(), nil
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, AddTurnUpdate,
		func(ctx workflow.Context, req AddTurnRequest) (AddTurnResult, error) {
			writes++
			turnsThisRun++
			index := p.add(req.Request, workflow.Now(ctx))
			return AddTurnResult{State: p.copy(), TurnIndex: index}, nil
		},
		workflow.UpdateHandlerOptions{},
	); err != nil {
		return err
	}

	touch := workflow.GetSignalChannel(ctx, TouchSignal)
	complete := workflow.GetSignalChannel(ctx, CompleteTurnSignal)
	drain := func() {
		for touch.ReceiveAsync(nil) {
			writes++
		}
		var req CompleteTurnRequest
		for complete.ReceiveAsync(&req) {
			writes++
			p.complete(req.TurnIndex, req.Outcome, workflow.Now(ctx))
		}
	}

	for {
		seen := writes
		ok, err := workflow.AwaitWithTimeout(ctx, PageIdleTimeout, func() bool {
			return writes != seen || touch.Len() > 0 || complete.Len() > 0
		})
		if err != nil {
			return err
		}
		drain()
		if !ok && writes == seen {
			// Idle: the page expires. Let an update that raced the timer
			// finish first.
			if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
				return err
			}
			drain()
			if writes == seen {
				return nil
			}
			continue
		}
		if turnsThisRun >= pageContinueAsNewTurns || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
				return err
			}
			drain()
			return workflow.NewContinueAsNewError(ctx, PageWorkflow, PageInput{
				SessionID: p.SessionID, Issue: p.Issue, Secret: p.Secret, Turns: p.Turns, FirstTurn: p.FirstTurn,
			})
		}
	}
}

func (p *PageState) copy() PageState {
	c := *p
	c.Turns = append([]Turn{}, p.Turns...)
	return c
}

// add appends a pending turn and returns its absolute index.
func (p *PageState) add(request string, now time.Time) int {
	p.Turns = append(p.Turns, Turn{Request: clip(request), Status: TurnPending, StartedAt: isoTime(now)})
	if over := len(p.Turns) - MaxTurns; over > 0 {
		p.Turns = append([]Turn{}, p.Turns[over:]...)
		p.FirstTurn += over
	}
	return p.FirstTurn + len(p.Turns) - 1
}

// complete records a turn's outcome; false for an index no longer (or never)
// on the page.
func (p *PageState) complete(index int, o Outcome, now time.Time) bool {
	i := index - p.FirstTurn
	if i < 0 || i >= len(p.Turns) {
		return false
	}
	t := &p.Turns[i]
	t.Status = o.Status
	if o.Result != "" {
		t.Result = clip(o.Result)
	}
	if o.Error != "" {
		t.Error = clip(o.Error)
	}
	t.CompletedAt = isoTime(now)
	return true
}

// clip cuts s to MaxFieldBytes on a rune boundary.
func clip(s string) string {
	if len(s) <= MaxFieldBytes {
		return s
	}
	cut := MaxFieldBytes
	for cut > 0 && !runeStart(s[cut]) {
		cut--
	}
	return s[:cut] + "\n\n… (truncated)"
}

func runeStart(b byte) bool { return b&0xC0 != 0x80 }

// isoTime formats t like JavaScript's Date.toISOString().
func isoTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
