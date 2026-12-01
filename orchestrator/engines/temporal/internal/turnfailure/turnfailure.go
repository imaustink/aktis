// Package turnfailure turns a failed chat turn into text a user can read, and
// marks model answers that can't be used as non-retryable.
//
// A turn that fails inside an activity (a model call, a tool run) used to
// reach the chat as Temporal's whole error chain: nested "activity error
// (type: PlanAction, scheduledEventID: 126, ...)" wrappers with worker pod
// names, repeated per retry. That text means nothing to the person chatting,
// and the details belong in the engine's log. Errors the workflow wrote
// itself (a forced agent that doesn't exist, a missing caller identity) are
// already meant to be read, and are left alone.
package turnfailure

import (
	"errors"

	"go.temporal.io/sdk/temporal"

	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
)

// Application error types for a model answer that can't be used. They survive
// Temporal's serialization (the Go error identity doesn't), so Message can
// tell them apart on the far side of a workflow update.
const (
	TypeAnswerCutOff = "LLMAnswerCutOff"
	TypeRefused      = "LLMRefused"
	TypeFiltered     = "LLMFiltered"
	TypeEmptyAnswer  = "LLMEmptyAnswer"
)

// FromLLM marks an llm package "unusable answer" error as non-retryable, with
// its type. Re-sending the same prompt mostly gets the same answer, so
// Temporal's retries only multiplied the cost. Any other error is returned
// unchanged and keeps its normal retry behavior.
func FromLLM(err error) error {
	var typ string
	switch {
	case errors.Is(err, llm.ErrIncomplete):
		typ = TypeAnswerCutOff
	case errors.Is(err, llm.ErrRefused):
		typ = TypeRefused
	case errors.Is(err, llm.ErrFiltered):
		typ = TypeFiltered
	case errors.Is(err, llm.ErrEmpty):
		typ = TypeEmptyAnswer
	default:
		return err
	}
	return temporal.NewNonRetryableApplicationError(err.Error(), typ, err)
}

// Messages shown in the chat.
const (
	MessageCutOff = "My reply was cut off before it finished, so I couldn't use it. Please try again; " +
		"if it keeps happening, try asking for a smaller piece at a time."
	MessageRefused  = "The model declined to answer that request."
	MessageFiltered = "The model provider's content filter blocked the answer to that request."
	MessageEmpty    = "The model returned an empty answer. Please try again."
	MessageGeneric  = "Something went wrong while handling that message, so it wasn't answered. Please try again. " +
		"If it keeps happening, an administrator can find the details in the engine's logs."
)

// Message is the text to show for a failed turn. A failure inside an activity
// gets a plain message (a specific one for an unusable model answer); any
// other error keeps its own text, without Temporal's wrapper.
func Message(err error) string {
	if err == nil {
		return ""
	}
	inActivity := false
	for cur := err; cur != nil; cur = errors.Unwrap(cur) {
		if _, ok := cur.(*temporal.ActivityError); ok {
			inActivity = true
		}
		if app, ok := cur.(*temporal.ApplicationError); ok {
			switch app.Type() {
			case TypeAnswerCutOff:
				return MessageCutOff
			case TypeRefused:
				return MessageRefused
			case TypeFiltered:
				return MessageFiltered
			case TypeEmptyAnswer:
				return MessageEmpty
			}
		}
	}
	if inActivity {
		return MessageGeneric
	}
	// A workflow's own error crosses Temporal as an ApplicationError whose
	// Error() appends "(type: wrapError, retryable: true): <cause>"; its
	// Message() is the text the workflow wrote.
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		return app.Message()
	}
	return err.Error()
}
