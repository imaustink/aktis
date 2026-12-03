package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSourceQuery(t *testing.T) {
	t.Run("accepts every known field", func(t *testing.T) {
		q, err := ParseSourceQuery([]byte(`{"text":"deploy","title":"Run","author":"Ana Lopez","after":"2026-09-01","before":"2026-10-01","type":"page","sort":"newest","limit":3}`))
		require.NoError(t, err)
		assert.Equal(t, SourceQuery{Text: "deploy", Title: "Run", Author: "Ana Lopez", After: "2026-09-01", Before: "2026-10-01", Type: "page", Sort: "newest", Limit: 3}, q)
	})

	t.Run("reads null as absent and an empty body as the empty query", func(t *testing.T) {
		q, err := ParseSourceQuery([]byte(`{"text":null,"sort":null,"limit":null}`))
		require.NoError(t, err)
		assert.Equal(t, SourceQuery{}, q)
		q, err = ParseSourceQuery([]byte("  "))
		require.NoError(t, err)
		assert.Equal(t, SourceQuery{}, q)
	})

	t.Run("accepts an integral float limit, as JSON.parse would", func(t *testing.T) {
		q, err := ParseSourceQuery([]byte(`{"limit":5.0}`))
		require.NoError(t, err)
		assert.Equal(t, 5, q.Limit)
	})

	cases := []struct{ label, body, want string }{
		{"a non-object body", `[1,2]`, "must be a JSON object"},
		{"a scalar body", `42`, "must be a JSON object"},
		{"malformed JSON", `{not json`, "not valid JSON"},
		{"a non-string field", `{"author":7}`, "author must be a string"},
		{"a date in the wrong form", `{"after":"10/01/2026"}`, "after must be a date"},
		{"a date that is not on the calendar", `{"before":"2026-02-30"}`, "before must be a date"},
		{"an unknown sort", `{"sort":"popular"}`, "sort must be one of"},
		{"a fractional limit", `{"limit":2.5}`, "limit must be a positive integer"},
		{"a zero limit", `{"limit":0}`, "limit must be a positive integer"},
		{"a string limit", `{"limit":"5"}`, "limit must be a positive integer"},
		{"an unknown field", `{"space":"OTHER"}`, "unknown query field(s): space"},
	}
	for _, c := range cases {
		t.Run("rejects "+c.label, func(t *testing.T) {
			_, err := ParseSourceQuery([]byte(c.body))
			var qe *QueryValidationError
			require.ErrorAs(t, err, &qe)
			assert.Contains(t, qe.Message, c.want)
		})
	}

	t.Run("names unknown fields in the order sent", func(t *testing.T) {
		_, err := ParseSourceQuery([]byte(`{"zeta":1,"text":"x","alpha":2}`))
		require.EqualError(t, err, "unknown query field(s): zeta, alpha")
	})
}

func TestIsCalendarDate(t *testing.T) {
	assert.True(t, IsCalendarDate("2024-02-29"))
	assert.False(t, IsCalendarDate("2026-02-29"))
	assert.False(t, IsCalendarDate("2026-2-01"))
	assert.False(t, IsCalendarDate("2026-13-01"))
}

func TestResolveQuery(t *testing.T) {
	t.Run("applies the defaults", func(t *testing.T) {
		r, err := ResolveQuery(SourceQuery{})
		require.NoError(t, err)
		assert.Equal(t, ResolvedQuery{Sort: SortNewest, Limit: QueryDefaultLimit}, r)
	})

	t.Run("sorts by relevance only when there are words", func(t *testing.T) {
		r, _ := ResolveQuery(SourceQuery{Text: " deploy "})
		assert.Equal(t, SortRelevance, r.Sort)
		assert.Equal(t, "deploy", r.Text)
		r, _ = ResolveQuery(SourceQuery{Text: "   ", Sort: SortRelevance})
		assert.Equal(t, SortNewest, r.Sort)
		assert.Empty(t, r.Text)
		r, _ = ResolveQuery(SourceQuery{Text: "x", Sort: SortOldest})
		assert.Equal(t, SortOldest, r.Sort)
	})

	t.Run("lower-cases type and caps the limit", func(t *testing.T) {
		r, _ := ResolveQuery(SourceQuery{Type: " PDF ", Limit: 500})
		assert.Equal(t, "pdf", r.Type)
		assert.Equal(t, QueryMaxLimit, r.Limit)
	})

	t.Run("re-checks dates, because a driver is also called directly", func(t *testing.T) {
		_, err := ResolveQuery(SourceQuery{After: "2026-01-01' OR 1=1"})
		var qe *QueryValidationError
		require.ErrorAs(t, err, &qe)
		assert.Contains(t, qe.Message, `after must be a date in YYYY-MM-DD form, got "2026-01-01' OR 1=1"`)
	})
}

func ref(id string) ResourceRef { return ResourceRef{ID: id, Title: id, URL: "https://x/" + id} }

func ids(page ListPage) []string {
	out := []string{}
	for _, r := range page.Resources {
		out = append(out, r.ID)
	}
	return out
}

func TestListWildcard(t *testing.T) {
	ctx := context.Background()
	noEnumerate := func(context.Context, Credentials) ([]string, error) {
		t.Fatal("enumerate must not be called")
		return nil, nil
	}

	t.Run("uses the cap (AllowedUnits) and never enumerates when it is set", func(t *testing.T) {
		page, err := ListWildcard(ctx, Scope{All: true, AllowedUnits: []string{"C1", "C2"}}, Credentials{}, noEnumerate,
			func(u string) Scope { return Scope{Channel: u} },
			func(_ context.Context, s Scope, _ Credentials, _ string) (ListPage, error) {
				return ListPage{Resources: []ResourceRef{ref(s.Channel + "-1")}}, nil
			})
		require.NoError(t, err)
		assert.Equal(t, []string{"C1-1", "C2-1"}, ids(page))
		assert.Empty(t, page.Cursor)
	})

	t.Run("enumerates units when the Connection sets no cap", func(t *testing.T) {
		calls := 0
		page, err := ListWildcard(ctx, Scope{All: true}, Credentials{},
			func(context.Context, Credentials) ([]string, error) { calls++; return []string{"S1", "S2"}, nil },
			func(u string) Scope { return Scope{Space: u} },
			func(_ context.Context, s Scope, _ Credentials, _ string) (ListPage, error) {
				return ListPage{Resources: []ResourceRef{ref(s.Space)}}, nil
			})
		require.NoError(t, err)
		assert.Equal(t, 1, calls)
		assert.Equal(t, []string{"S1", "S2"}, ids(page))
	})

	t.Run("fully paginates each unit, following its per-unit cursor", func(t *testing.T) {
		calls := 0
		page, err := ListWildcard(ctx, Scope{All: true, AllowedUnits: []string{"F1"}}, Credentials{}, noEnumerate,
			func(u string) Scope { return Scope{FolderID: u} },
			func(_ context.Context, s Scope, _ Credentials, since string) (ListPage, error) {
				calls++
				if since == "" {
					return ListPage{Resources: []ResourceRef{ref(s.FolderID + "-p1")}, Cursor: "next"}, nil
				}
				return ListPage{Resources: []ResourceRef{ref(s.FolderID + "-p2")}}, nil
			})
		require.NoError(t, err)
		assert.Equal(t, []string{"F1-p1", "F1-p2"}, ids(page))
		assert.Equal(t, 2, calls)
	})

	t.Run("treats a present-but-empty cap as ZERO units, not 'everything'", func(t *testing.T) {
		page, err := ListWildcard(ctx, Scope{All: true, AllowedUnits: []string{}}, Credentials{}, noEnumerate,
			func(u string) Scope { return Scope{Channel: u} },
			func(context.Context, Scope, Credentials, string) (ListPage, error) {
				t.Fatal("listUnit must not be called")
				return ListPage{}, nil
			})
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("de-dupes a resource that sits in several units", func(t *testing.T) {
		page, err := ListWildcard(ctx, Scope{All: true, AllowedUnits: []string{"A", "B"}}, Credentials{}, noEnumerate,
			func(u string) Scope { return Scope{Channel: u} },
			func(context.Context, Scope, Credentials, string) (ListPage, error) {
				return ListPage{Resources: []ResourceRef{ref("shared")}}, nil
			})
		require.NoError(t, err)
		assert.Equal(t, []string{"shared"}, ids(page))
	})

	t.Run("propagates a unit's failure", func(t *testing.T) {
		_, err := ListWildcard(ctx, Scope{All: true, AllowedUnits: []string{"A"}}, Credentials{}, noEnumerate,
			func(u string) Scope { return Scope{Channel: u} },
			func(context.Context, Scope, Credentials, string) (ListPage, error) {
				return ListPage{}, Transient("429")
			})
		assert.True(t, IsTransient(err))
	})
}

func TestSignatures(t *testing.T) {
	sig := HMACHex("secret", "payload")
	// Known-answer: echo -n payload | openssl dgst -sha256 -hmac secret
	assert.Equal(t, "b82fcb791acec57859b989b430a826488ce2e479fdf92326bd0a2e8375a42ba4", sig)
	assert.True(t, SignaturesMatch(sig, HMACHex("secret", "payload")))
	assert.False(t, SignaturesMatch(sig, HMACHex("secret", "payload!")))
	assert.False(t, SignaturesMatch(sig, "deadbeef"))

	now := time.UnixMilli(1_700_000_000_000)
	assert.True(t, WithinReplayWindow("1700000000", now))
	assert.True(t, WithinReplayWindow(fmt.Sprint(now.Add(-4*time.Minute).Unix()), now))
	assert.False(t, WithinReplayWindow(fmt.Sprint(now.Add(-time.Hour).Unix()), now))
	assert.False(t, WithinReplayWindow("", now))
	assert.False(t, WithinReplayWindow("soon", now))
}

func TestWireShapes(t *testing.T) {
	marshal := func(v any) string {
		b, err := json.Marshal(v)
		require.NoError(t, err)
		return string(b)
	}

	// The JSON corpus-sync and agent-orchestrator read: optional fields absent
	// rather than empty, and arrays never null.
	assert.Equal(t, `{"resources":[]}`, marshal(ListPage{}))
	assert.Equal(t, `{"resources":[{"id":"1","title":"t","url":"u"}],"cursor":"c"}`,
		marshal(ListPage{Resources: []ResourceRef{{ID: "1", Title: "t", URL: "u"}}, Cursor: "c"}))
	assert.Equal(t, `{"id":"1","title":"t","url":"u","version":"7","acl":{"principals":[],"permissive":true},"markdown":"body","extraction":"pdftotext/1"}`,
		marshal(Document{ResourceRef: ResourceRef{ID: "1", Title: "t", URL: "u", Version: "7", ACL: &ACL{Permissive: true}}, Markdown: "body", Extraction: "pdftotext/1"}))
	assert.Equal(t, `{"id":"1","title":"t","url":"u","markdown":""}`, marshal(Document{ResourceRef: ResourceRef{ID: "1", Title: "t", URL: "u"}}))
	assert.Equal(t, `{"hits":[]}`, marshal(QueryResult{}))
	assert.Equal(t, `{"hits":[],"unsupported":["title"]}`, marshal(QueryResult{Unsupported: []string{"title"}}))
	assert.Equal(t, `{"id":"9","title":"R","url":"u","excerpt":"e"}`, marshal(SearchHit{ResourceRef: ResourceRef{ID: "9", Title: "R", URL: "u"}, Excerpt: "e"}))
	assert.Equal(t, `{"allowed":false,"title":"","url":""}`, marshal(ProbeResult{}))
}

func TestClassifiedErrors(t *testing.T) {
	cause := errors.New("boom")
	err := fmt.Errorf("wrapped: %w", Permanent("gdrive file x: %w", cause))
	assert.True(t, IsPermanent(err))
	assert.False(t, IsTransient(err))
	assert.ErrorIs(t, err, cause)
	assert.Equal(t, "gdrive file x: boom", Permanent("gdrive file x: %w", cause).Error())
	assert.True(t, IsDenied(Denied("no")))
	assert.True(t, IsTransient(Transient("429")))
}
