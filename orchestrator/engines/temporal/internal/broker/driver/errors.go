package driver

import (
	"errors"
	"fmt"
)

// PermissionDeniedError: the source says this caller may not read it. Drop
// the candidate. The broker answers 403 (and 401 for a webhook that did not
// verify).
type PermissionDeniedError struct {
	Message string
	Cause   error
}

func (e *PermissionDeniedError) Error() string { return e.Message }
func (e *PermissionDeniedError) Unwrap() error { return e.Cause }

// TransientError: we could not find out — a 429, a 5xx, a timeout. The broker
// answers 503.
//
// Deliberately NOT a denial. Treating it as one silently shrinks an answer in
// a way nobody can see, and makes the same question return different evidence
// depending on whether the source was busy.
type TransientError struct {
	Message string
	Cause   error
}

func (e *TransientError) Error() string { return e.Message }
func (e *TransientError) Unwrap() error { return e.Cause }

// PermanentError: the source will never answer this call, however many times
// we ask. The broker answers 500.
//
// Distinct from TransientError for one reason: a transient failure is retried
// and a permanent one must not be. Confluence's v1 content endpoints now
// return 410 Gone, and classifying that as transient means a sync loop that
// retries a removed endpoint forever, reporting "temporarily unavailable"
// about something that is never coming back. An unparseable PDF or Office
// file is permanent for the same reason: it does not improve on a second pass.
//
// It is not a denial either — the caller is not being refused, the call no
// longer exists — so it must not be swallowed the way a drop is. It should
// reach an operator.
type PermanentError struct {
	Message string
	Cause   error
}

func (e *PermanentError) Error() string { return e.Message }
func (e *PermanentError) Unwrap() error { return e.Cause }

// Denied builds a *PermissionDeniedError with a formatted message. A %w verb
// in format also records the cause.
func Denied(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	return &PermissionDeniedError{Message: err.Error(), Cause: errors.Unwrap(err)}
}

// Transient builds a *TransientError with a formatted message.
func Transient(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	return &TransientError{Message: err.Error(), Cause: errors.Unwrap(err)}
}

// Permanent builds a *PermanentError with a formatted message.
func Permanent(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	return &PermanentError{Message: err.Error(), Cause: errors.Unwrap(err)}
}

// IsDenied reports whether err is (or wraps) a *PermissionDeniedError.
func IsDenied(err error) bool {
	var target *PermissionDeniedError
	return errors.As(err, &target)
}

// IsTransient reports whether err is (or wraps) a *TransientError.
func IsTransient(err error) bool {
	var target *TransientError
	return errors.As(err, &target)
}

// IsPermanent reports whether err is (or wraps) a *PermanentError.
func IsPermanent(err error) bool {
	var target *PermanentError
	return errors.As(err, &target)
}
