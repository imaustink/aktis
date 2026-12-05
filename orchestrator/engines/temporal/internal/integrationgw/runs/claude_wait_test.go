package runs

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// The result fetch can be cut short by the Wait timeout in more than one
// shape, a moment before the wait's own context says so.
func TestIsWaitCut(t *testing.T) {
	for _, err := range []error{
		context.DeadlineExceeded,
		fmt.Errorf("get: %w", context.Canceled),
		serviceerror.NewDeadlineExceeded("context deadline exceeded"),
		serviceerror.NewCanceled("stream terminated by RST_STREAM with error code: CANCEL"),
		grpcstatus.Error(codes.DeadlineExceeded, "x"),
		grpcstatus.Error(codes.Canceled, "x"),
	} {
		assert.True(t, isWaitCut(err), "%v", err)
	}
	for _, err := range []error{
		errors.New("workflow failed"),
		serviceerror.NewNotFound("gone"),
		grpcstatus.Error(codes.Unavailable, "x"),
	} {
		assert.False(t, isWaitCut(err), "%v", err)
	}
}
