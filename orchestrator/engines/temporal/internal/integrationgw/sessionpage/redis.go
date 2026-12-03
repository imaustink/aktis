package sessionpage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultRedisPrefix is the key prefix the TypeScript gateway used; keep it so
// links posted before the port keep resolving.
const DefaultRedisPrefix = "sessionPage:"

// RedisTTL is how long an entry (and its token mapping) lives after its last
// write.
const RedisTTL = 30 * 24 * time.Hour

// RedisStore is a Redis-backed [Store], so a posted page link survives a
// gateway pod restart. Two keys per entry: `<prefix>session:<sessionId>`
// holding the entry's JSON, and `<prefix>token:<token>` holding just the
// sessionId it maps to, both with [RedisTTL].
//
// Same soft-fail-and-log posture as the identity-link store: a Redis error
// degrades to "page/turn temporarily unavailable", never an error that would
// take down the webhook-relay path. No distributed locking around the
// read-modify-write in AddTurn/CompleteTurn/GetOrCreate -- acceptable for this
// store's low, mostly single-writer-per-session traffic (one gateway pod
// driving one triage run at a time per issue).
type RedisStore struct {
	client redis.UniversalClient
	prefix string
	owned  bool
}

// NewRedisStore wraps an existing client. An empty prefix means
// [DefaultRedisPrefix]. Close does not close a client passed in here.
func NewRedisStore(client redis.UniversalClient, prefix string) *RedisStore {
	if prefix == "" {
		prefix = DefaultRedisPrefix
	}
	return &RedisStore{client: client, prefix: prefix}
}

// NewRedisStoreFromURL dials url (redis:// or rediss://) with the default
// prefix and two retries per command, as the TypeScript gateway did.
func NewRedisStoreFromURL(url string) (*RedisStore, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("session page redis url: %w", err)
	}
	opts.MaxRetries = 2
	s := NewRedisStore(redis.NewClient(opts), "")
	s.owned = true
	return s, nil
}

// Close closes the underlying client if this store created it.
func (s *RedisStore) Close() error {
	if !s.owned {
		return nil
	}
	return s.client.Close()
}

func (s *RedisStore) sessionKey(sessionID string) string { return s.prefix + "session:" + sessionID }
func (s *RedisStore) tokenKey(token string) string       { return s.prefix + "token:" + token }

func (s *RedisStore) readSession(ctx context.Context, sessionID string) (Entry, bool) {
	raw, err := s.client.Get(ctx, s.sessionKey(sessionID)).Result()
	if errors.Is(err, redis.Nil) || (err == nil && raw == "") {
		return Entry{}, false
	}
	if err != nil {
		log.Printf("RedisSessionPageStore.readSession failed (treating as miss): %v", err)
		return Entry{}, false
	}
	var e Entry
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		log.Printf("RedisSessionPageStore.readSession failed (treating as miss): %v", err)
		return Entry{}, false
	}
	if e.Turns == nil {
		e.Turns = []Turn{}
	}
	return e, true
}

func (s *RedisStore) write(ctx context.Context, e Entry) {
	raw, err := json.Marshal(e)
	if err == nil {
		err = s.client.Set(ctx, s.sessionKey(e.SessionID), raw, RedisTTL).Err()
	}
	if err == nil {
		err = s.client.Set(ctx, s.tokenKey(e.Token), e.SessionID, RedisTTL).Err()
	}
	if err != nil {
		log.Printf("RedisSessionPageStore.write failed (ignored): %v", err)
	}
}

// GetOrCreate implements [Store].
func (s *RedisStore) GetOrCreate(ctx context.Context, sessionID string, issue IssueRef) Entry {
	if e, ok := s.readSession(ctx, sessionID); ok {
		return e
	}
	e := newEntry(sessionID, issue)
	s.write(ctx, e)
	return e
}

// GetByToken implements [Store].
func (s *RedisStore) GetByToken(ctx context.Context, token string) (Entry, bool) {
	sessionID, err := s.client.Get(ctx, s.tokenKey(token)).Result()
	if errors.Is(err, redis.Nil) || (err == nil && sessionID == "") {
		return Entry{}, false
	}
	if err != nil {
		log.Printf("RedisSessionPageStore.getByToken failed (treating as miss): %v", err)
		return Entry{}, false
	}
	return s.readSession(ctx, sessionID)
}

// AddTurn implements [Store].
func (s *RedisStore) AddTurn(ctx context.Context, sessionID, request string) (AddedTurn, bool) {
	e, ok := s.readSession(ctx, sessionID)
	if !ok {
		return AddedTurn{}, false
	}
	i := appendPending(&e, request)
	s.write(ctx, e)
	return AddedTurn{Entry: e, TurnIndex: i}, true
}

// CompleteTurn implements [Store].
func (s *RedisStore) CompleteTurn(ctx context.Context, sessionID string, turnIndex int, outcome Outcome) {
	e, ok := s.readSession(ctx, sessionID)
	if !ok || !complete(&e, turnIndex, outcome) {
		return
	}
	s.write(ctx, e)
}

// SetLive implements [Store].
func (s *RedisStore) SetLive(ctx context.Context, sessionID string, live *Live) {
	e, ok := s.readSession(ctx, sessionID)
	if !ok {
		return
	}
	e.Live = live
	s.write(ctx, e)
}
