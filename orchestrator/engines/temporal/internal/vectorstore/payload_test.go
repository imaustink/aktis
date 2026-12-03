package vectorstore

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPayloadCarriesIndexVersionOnlyWhenSet(t *testing.T) {
	record := Record{ID: "c1", Roles: []string{"r"}, Descriptor: json.RawMessage(`{}`)}

	payload := payloadOf(record)
	require.NotContains(t, payload, "indexVersion", "a catalog record's payload is unchanged")
	require.Equal(t, "c1", payload["id"])
	require.Equal(t, "{}", payload["descriptor"])

	record.IndexVersion = "indexer/1@m"
	require.Equal(t, "indexer/1@m", payloadOf(record)["indexVersion"])
}
