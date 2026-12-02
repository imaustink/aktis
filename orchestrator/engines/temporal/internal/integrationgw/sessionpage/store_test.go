package sessionpage

import (
	"context"
	"encoding/json"
	"regexp"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var widgets = IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 1}

// storeContract runs the behaviour every Store must share against both
// implementations.
func storeContract(t *testing.T, newStore func(t *testing.T) Store) {
	ctx := context.Background()

	t.Run("creates one entry per session id and reuses it on subsequent calls", func(t *testing.T) {
		s := newStore(t)
		first := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
		second := s.GetOrCreate(ctx, "github:acme/widgets#1", IssueRef{Owner: "other", Repo: "x", IssueNumber: 9})
		assert.Equal(t, first.Token, second.Token)
		assert.Equal(t, "acme", second.Owner, "the stored issue wins over a later caller's")
		assert.Equal(t, 1, second.IssueNumber)
	})

	t.Run("generates a 43-char base64url token", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "s", widgets)
		assert.Regexp(t, regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`), e.Token)
		other := s.GetOrCreate(ctx, "s2", widgets)
		assert.NotEqual(t, e.Token, other.Token)
	})

	t.Run("looks entries up by token", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
		got, ok := s.GetByToken(ctx, e.Token)
		require.True(t, ok)
		assert.Equal(t, e, got)
		_, ok = s.GetByToken(ctx, "nope")
		assert.False(t, ok)
	})

	t.Run("does not create an entry when adding a turn for an unknown session id", func(t *testing.T) {
		s := newStore(t)
		_, ok := s.AddTurn(ctx, "github:acme/widgets#404", "hello")
		assert.False(t, ok)
		_, ok = s.GetByToken(ctx, "anything")
		assert.False(t, ok)
	})

	t.Run("appends and completes turns in order", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
		added, ok := s.AddTurn(ctx, e.SessionID, "do the thing")
		require.True(t, ok)
		assert.Equal(t, 0, added.TurnIndex)
		turn := added.Entry.Turns[added.TurnIndex]
		assert.Equal(t, "do the thing", turn.Request)
		assert.Equal(t, TurnPending, turn.Status)
		assert.Regexp(t, `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`, turn.StartedAt)

		second, ok := s.AddTurn(ctx, e.SessionID, "and another")
		require.True(t, ok)
		assert.Equal(t, 1, second.TurnIndex)

		s.CompleteTurn(ctx, e.SessionID, added.TurnIndex, Outcome{Status: TurnSucceeded, Result: "done"})
		got, ok := s.GetByToken(ctx, e.Token)
		require.True(t, ok)
		require.Len(t, got.Turns, 2)
		assert.Equal(t, TurnSucceeded, got.Turns[0].Status)
		assert.Equal(t, "done", got.Turns[0].Result)
		assert.Equal(t, "do the thing", got.Turns[0].Request)
		assert.NotEmpty(t, got.Turns[0].CompletedAt)
		assert.Equal(t, TurnPending, got.Turns[1].Status)

		s.CompleteTurn(ctx, e.SessionID, 1, Outcome{Status: TurnFailed, Error: "boom"})
		got, _ = s.GetByToken(ctx, e.Token)
		assert.Equal(t, TurnFailed, got.Turns[1].Status)
		assert.Equal(t, "boom", got.Turns[1].Error)
	})

	t.Run("completing an out-of-range turn index is a no-op", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
		s.CompleteTurn(ctx, e.SessionID, 5, Outcome{Status: TurnSucceeded, Result: "done"})
		s.CompleteTurn(ctx, e.SessionID, -1, Outcome{Status: TurnSucceeded, Result: "done"})
		s.CompleteTurn(ctx, "unknown", 0, Outcome{Status: TurnSucceeded, Result: "done"})
		got, _ := s.GetByToken(ctx, e.Token)
		assert.Empty(t, got.Turns)
	})

	t.Run("sets and clears cached live-tunnel info (ADR 0026)", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)

		s.SetLive(ctx, e.SessionID, &Live{AgentRunID: "run-42"})
		got, _ := s.GetByToken(ctx, e.Token)
		assert.Equal(t, &Live{AgentRunID: "run-42"}, got.Live)

		s.SetLive(ctx, e.SessionID, &Live{AgentRunID: "run-42", OpencodeSessionID: "ses_abc123"})
		got, _ = s.GetByToken(ctx, e.Token)
		assert.Equal(t, &Live{AgentRunID: "run-42", OpencodeSessionID: "ses_abc123"}, got.Live)

		s.SetLive(ctx, e.SessionID, nil)
		got, _ = s.GetByToken(ctx, e.Token)
		assert.Nil(t, got.Live)
	})

	t.Run("setLive on an unknown session id is a no-op", func(t *testing.T) {
		s := newStore(t)
		s.SetLive(ctx, "github:acme/widgets#404", &Live{AgentRunID: "run-1"})
		_, ok := s.AddTurn(ctx, "github:acme/widgets#404", "x")
		assert.False(t, ok)
	})

	t.Run("returned entries are copies", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "s", widgets)
		added, _ := s.AddTurn(ctx, "s", "x")
		added.Entry.Turns[0].Request = "tampered"
		got, _ := s.GetByToken(ctx, e.Token)
		assert.Equal(t, "x", got.Turns[0].Request)
	})
}

func TestMemoryStore(t *testing.T) {
	storeContract(t, func(*testing.T) Store { return NewMemoryStore() })
}

func newMiniredisStore(t *testing.T) (*RedisStore, *miniredis.Miniredis) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisStore(client, ""), mr
}

func TestRedisStore(t *testing.T) {
	storeContract(t, func(t *testing.T) Store {
		s, _ := newMiniredisStore(t)
		return s
	})
}

func TestRedisStoreKeySpaceAndTTL(t *testing.T) {
	ctx := context.Background()
	s, mr := newMiniredisStore(t)
	e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)

	sessionKey := "sessionPage:session:github:acme/widgets#1"
	tokenKey := "sessionPage:token:" + e.Token
	require.True(t, mr.Exists(sessionKey))
	require.True(t, mr.Exists(tokenKey))
	assert.Equal(t, 30*24*time.Hour, mr.TTL(sessionKey))
	assert.Equal(t, 30*24*time.Hour, mr.TTL(tokenKey))

	mapped, err := mr.Get(tokenKey)
	require.NoError(t, err)
	assert.Equal(t, "github:acme/widgets#1", mapped)

	raw, err := mr.Get(sessionKey)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &fields))
	assert.Equal(t, map[string]any{
		"token": e.Token, "sessionId": "github:acme/widgets#1",
		"owner": "acme", "repo": "widgets", "issueNumber": float64(1), "turns": []any{},
	}, fields, "same JSON shape as the TypeScript gateway (no live key, empty turns array)")
}

func TestRedisStoreReadsEntriesWrittenByTheTypeScriptGateway(t *testing.T) {
	ctx := context.Background()
	s, mr := newMiniredisStore(t)
	// Verbatim shape of JSON.stringify(entry) from session-page-store.ts.
	require.NoError(t, mr.Set("sessionPage:session:sess-1",
		`{"token":"tok","sessionId":"sess-1","owner":"acme","repo":"widgets","issueNumber":7,`+
			`"turns":[{"request":"hi","status":"succeeded","startedAt":"2026-01-01T00:00:00.000Z","result":"ok","completedAt":"2026-01-01T00:00:05.123Z"}],`+
			`"live":{"agentRunId":"run-1","opencodeSessionId":"ses_x"}}`))
	require.NoError(t, mr.Set("sessionPage:token:tok", "sess-1"))

	got, ok := s.GetByToken(ctx, "tok")
	require.True(t, ok)
	assert.Equal(t, Entry{
		Token: "tok", SessionID: "sess-1", Owner: "acme", Repo: "widgets", IssueNumber: 7,
		Turns: []Turn{{Request: "hi", Status: TurnSucceeded, Result: "ok", StartedAt: "2026-01-01T00:00:00.000Z", CompletedAt: "2026-01-01T00:00:05.123Z"}},
		Live:  &Live{AgentRunID: "run-1", OpencodeSessionID: "ses_x"},
	}, got)
}

func TestRedisStoreCustomPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	s := NewRedisStore(client, "p:")
	e := s.GetOrCreate(context.Background(), "x", widgets)
	assert.True(t, mr.Exists("p:session:x"))
	assert.True(t, mr.Exists("p:token:"+e.Token))
}

func TestRedisStoreSoftFailsWhenRedisIsDown(t *testing.T) {
	ctx := context.Background()
	s, mr := newMiniredisStore(t)
	e := s.GetOrCreate(ctx, "s", widgets)
	mr.Close()

	// Reads are misses, writes are dropped -- nothing panics or blocks.
	_, ok := s.GetByToken(ctx, e.Token)
	assert.False(t, ok)
	_, ok = s.AddTurn(ctx, "s", "x")
	assert.False(t, ok)
	s.CompleteTurn(ctx, "s", 0, Outcome{Status: TurnSucceeded})
	s.SetLive(ctx, "s", &Live{AgentRunID: "r"})
	fresh := s.GetOrCreate(ctx, "s2", widgets)
	assert.Equal(t, "s2", fresh.SessionID, "GetOrCreate still hands back an entry")
}

func TestRedisStoreCorruptEntryIsAMiss(t *testing.T) {
	s, mr := newMiniredisStore(t)
	require.NoError(t, mr.Set("sessionPage:session:s", "{not json"))
	require.NoError(t, mr.Set("sessionPage:token:t", "s"))
	_, ok := s.GetByToken(context.Background(), "t")
	assert.False(t, ok)
}

func TestNewRedisStoreFromURL(t *testing.T) {
	mr := miniredis.RunT(t)
	s, err := NewRedisStoreFromURL("redis://" + mr.Addr())
	require.NoError(t, err)
	e := s.GetOrCreate(context.Background(), "s", widgets)
	got, ok := s.GetByToken(context.Background(), e.Token)
	require.True(t, ok)
	assert.Equal(t, e.Token, got.Token)
	require.NoError(t, s.Close())

	_, err = NewRedisStoreFromURL("http://nope")
	assert.Error(t, err)
}
