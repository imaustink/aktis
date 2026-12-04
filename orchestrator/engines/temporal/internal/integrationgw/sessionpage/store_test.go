package sessionpage

import (
	"context"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var widgets = IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 1}

// storeContract runs the behaviour every Store must share against both
// implementations. A completed turn is a signal on Temporal, so reads after
// one wait for it (settled).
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

	t.Run("ends its token in 32 random bytes, base64url", func(t *testing.T) {
		s := newStore(t)
		e := s.GetOrCreate(ctx, "s", widgets)
		assert.Regexp(t, regexp.MustCompile(`(^|\.)[A-Za-z0-9_-]{43}$`), e.Token)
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
		got := settled(t, s, e.Token, func(e Entry) bool { return e.Turns[0].Status != TurnPending })
		require.Len(t, got.Turns, 2)
		assert.Equal(t, TurnSucceeded, got.Turns[0].Status)
		assert.Equal(t, "done", got.Turns[0].Result)
		assert.Equal(t, "do the thing", got.Turns[0].Request)
		assert.NotEmpty(t, got.Turns[0].CompletedAt)
		assert.Equal(t, TurnPending, got.Turns[1].Status)

		s.CompleteTurn(ctx, e.SessionID, 1, Outcome{Status: TurnFailed, Error: "boom"})
		got = settled(t, s, e.Token, func(e Entry) bool { return e.Turns[1].Status != TurnPending })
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

// settled reads token's page until done holds for it.
func settled(t *testing.T, s Store, token string, done func(Entry) bool) Entry {
	t.Helper()
	var got Entry
	require.Eventually(t, func() bool {
		var ok bool
		got, ok = s.GetByToken(context.Background(), token)
		return ok && done(got)
	}, 10*time.Second, 20*time.Millisecond)
	return got
}
