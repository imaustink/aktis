package facade

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// An id with none of the known prefixes -- such as a bare UUID a pre-0058
// process handed out -- names no turn.
func TestUnprefixedInvocationIDIs404(t *testing.T) {
	base := serve(t, &Server{Engine: newFakeEngine()})
	require.Equal(t, http.StatusNotFound, do(t, http.MethodGet, base+"/invoke/8d0f0b5e-0000-4000-8000-000000000000", nil, nil).StatusCode)
}
