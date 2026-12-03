package claudeauth

import (
	"context"
	"crypto/rand"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore/credstoretest"
)

const ns = "controller-agent"

type logSink struct {
	mu    sync.Mutex
	lines []string
}

func (l *logSink) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logSink) joined() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func newKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, 32)
	_, err := rand.Read(k)
	require.NoError(t, err)
	return k
}

func makeStore(t *testing.T, f *credstoretest.Secrets) *K8sSecretStore {
	t.Helper()
	s, err := NewK8sSecretStore(newKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, PollInterval: 20 * time.Millisecond, Logf: (&logSink{}).logf})
	require.NoError(t, err)
	return s
}

func allRaw(f *credstoretest.Secrets) string {
	var b strings.Builder
	for _, s := range f.All(ns) {
		b.WriteString(s.Name + "\n" + f.Raw(ns, s.Name))
	}
	return b.String()
}

var (
	setupRec = Record{Kind: KindSetupToken, Token: "sk-ant-oat01-supersecret", CreatedAt: "2026-07-22T00:00:00.000Z"}
	loginRec = Record{Kind: KindLogin, CredentialsJSON: `{"accessToken":"supersecret"}`, CreatedAt: "2026-07-22T00:00:00.000Z"}
)

func TestK8sStoreRoundTripsBothKindsIndependently(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(t, f)
	require.NoError(t, s.Set(ctx, "user-1", setupRec))
	require.NoError(t, s.Set(ctx, "user-1", loginRec))

	got, err := s.Get(ctx, "user-1", KindSetupToken)
	require.NoError(t, err)
	assert.Equal(t, &setupRec, got)
	got, _ = s.Get(ctx, "user-1", "") // "" means setup-token
	assert.Equal(t, &setupRec, got)
	got, _ = s.Get(ctx, "user-1", KindLogin)
	assert.Equal(t, &loginRec, got)

	got, _ = s.Get(ctx, "nobody", KindSetupToken)
	assert.Nil(t, got)
	got, _ = s.Get(ctx, "nobody", KindLogin)
	assert.Nil(t, got)

	raw := allRaw(f)
	assert.NotContains(t, raw, "sk-ant-oat01-supersecret")
	assert.NotContains(t, raw, "supersecret")
	// Distinct prefixes, TS-identical labels.
	var names []string
	for _, sec := range f.All(ns) {
		names = append(names, sec.Name)
		kind := sec.Labels["aktis.ai/claude-auth-kind"]
		assert.Equal(t, "claude-auth", sec.Labels["aktis.ai/credential"])
		assert.Equal(t, "user-1", sec.Labels["aktis.ai/subject"])
		assert.Equal(t, kind, string(sec.Data["kind"]))
		if kind == "login" {
			assert.Contains(t, sec.Data, "credentialsJson")
			assert.NotContains(t, sec.Data, "token")
		}
	}
	assert.Len(t, names, 2)
	assert.Regexp(t, `^claude-auth-login-[0-9a-f]{16}$`, names[0])
	assert.Regexp(t, `^claude-auth-setup-token-[0-9a-f]{16}$`, names[1])
}

func TestK8sStoreRejectsAMalformedKey(t *testing.T) {
	_, err := NewK8sSecretStore([]byte("short"), K8sStoreOptions{})
	assert.Error(t, err)
}

func TestK8sStoreDeleteIsPerKind(t *testing.T) {
	ctx := context.Background()
	s := makeStore(t, credstoretest.New())
	require.NoError(t, s.Set(ctx, "u", setupRec))
	require.NoError(t, s.Set(ctx, "u", loginRec))
	require.NoError(t, s.Delete(ctx, "u", KindLogin))
	got, _ := s.Get(ctx, "u", KindLogin)
	assert.Nil(t, got)
	got, _ = s.Get(ctx, "u", KindSetupToken)
	assert.Equal(t, &setupRec, got)
	require.NoError(t, s.Delete(ctx, "u", ""))
	got, _ = s.Get(ctx, "u", KindSetupToken)
	assert.Nil(t, got)
}

func TestK8sStoreRekey(t *testing.T) {
	ctx := context.Background()

	t.Run("moves, leaving nothing behind", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "openwebui:42", setupRec))
		res, err := s.Rekey(ctx, "openwebui:42", "github:alice", KindSetupToken)
		require.NoError(t, err)
		assert.Equal(t, RekeyMoved, res)
		got, _ := s.Get(ctx, "github:alice", KindSetupToken)
		assert.Equal(t, &setupRec, got)
		got, _ = s.Get(ctx, "openwebui:42", KindSetupToken)
		assert.Nil(t, got)
	})

	t.Run("moves only the requested kind", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "openwebui:42", setupRec))
		require.NoError(t, s.Set(ctx, "openwebui:42", loginRec))
		res, _ := s.Rekey(ctx, "openwebui:42", "github:alice", KindLogin)
		assert.Equal(t, RekeyMoved, res)
		got, _ := s.Get(ctx, "openwebui:42", KindSetupToken)
		assert.Equal(t, &setupRec, got)
		got, _ = s.Get(ctx, "github:alice", KindSetupToken)
		assert.Nil(t, got)
	})

	t.Run("refuses to overwrite the destination", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		current := Record{Kind: KindSetupToken, Token: "sk-ant-oat01-current", CreatedAt: "2026-07-23T00:00:00.000Z"}
		require.NoError(t, s.Set(ctx, "openwebui:42", setupRec))
		require.NoError(t, s.Set(ctx, "github:alice", current))
		res, _ := s.Rekey(ctx, "openwebui:42", "github:alice", KindSetupToken)
		assert.Equal(t, RekeyOccupied, res)
		got, _ := s.Get(ctx, "github:alice", KindSetupToken)
		assert.Equal(t, &current, got)
		got, _ = s.Get(ctx, "openwebui:42", KindSetupToken)
		assert.Equal(t, &setupRec, got, "the source is left alone too")
	})

	t.Run("a failed destination read is an error, not a free slot", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		current := Record{Kind: KindSetupToken, Token: "sk-ant-oat01-current", CreatedAt: "2026-07-23T00:00:00.000Z"}
		require.NoError(t, s.Set(ctx, "openwebui:42", setupRec))
		require.NoError(t, s.Set(ctx, "github:alice", current))
		f.FailNext("get", apierrors.NewTimeoutError("slow", 1))
		_, err := s.Rekey(ctx, "openwebui:42", "github:alice", KindSetupToken)
		require.Error(t, err)
		got, _ := s.Get(ctx, "github:alice", KindSetupToken)
		assert.Equal(t, &current, got, "the destination's credential is untouched")
		got, _ = s.Get(ctx, "openwebui:42", KindSetupToken)
		assert.Equal(t, &setupRec, got, "the source is left alone too")
	})

	t.Run("not-found rather than creating an empty record", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		res, _ := s.Rekey(ctx, "openwebui:42", "github:alice", KindSetupToken)
		assert.Equal(t, RekeyNotFound, res)
		assert.Empty(t, f.All(ns))
	})

	t.Run("a self-move is a no-op, not a delete", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "github:alice", setupRec))
		res, _ := s.Rekey(ctx, "github:alice", "github:alice", KindSetupToken)
		assert.Equal(t, RekeyOccupied, res)
		got, _ := s.Get(ctx, "github:alice", KindSetupToken)
		assert.Equal(t, &setupRec, got)
	})

	// Set swallows its own errors, so a move that deleted the source without
	// confirming the destination could drop the human's only credential.
	t.Run("keeps the source intact when the destination write fails", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		require.NoError(t, s.Set(ctx, "openwebui:42", setupRec))
		f.FailNext("create", apierrors.NewInternalError(assert.AnError))
		res, _ := s.Rekey(ctx, "openwebui:42", "github:alice", KindSetupToken)
		assert.Equal(t, RekeyNotFound, res)
		got, _ := s.Get(ctx, "openwebui:42", KindSetupToken)
		assert.Equal(t, &setupRec, got)
	})
}

func TestK8sStoreDegradesToAMissWhenTheAPIServerFails(t *testing.T) {
	f := credstoretest.New()
	sink := &logSink{}
	s, _ := NewK8sSecretStore(newKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, Logf: sink.logf})
	f.FailNext("get", apierrors.NewInternalError(assert.AnError))
	got, err := s.Get(context.Background(), "user-1", KindSetupToken)
	assert.NoError(t, err)
	assert.Nil(t, got)
	assert.Contains(t, sink.joined(), "treating as miss")
}

func TestK8sStoreUndecryptableRecordReadsAsAMiss(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	writer := makeStore(t, f)
	require.NoError(t, writer.Set(ctx, "u", setupRec))
	other := makeStore(t, f) // a different key
	got, err := other.Get(ctx, "u", KindSetupToken)
	assert.NoError(t, err)
	assert.Nil(t, got)
}

func TestK8sStoreListSubjects(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(t, f)
	require.NoError(t, s.Set(ctx, "github:a", loginRec))
	require.NoError(t, s.Set(ctx, "github:b", loginRec))
	require.NoError(t, s.Set(ctx, "github:c", setupRec))
	subjects, err := s.ListSubjects(ctx, KindLogin)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"github:a", "github:b"}, subjects)

	f.FailNext("list", credstoretest.Forbidden(""))
	_, err = s.ListSubjects(ctx, KindLogin)
	assert.Error(t, err, "a failed list is not an empty store")
}

func TestK8sStoreWritebackGrants(t *testing.T) {
	ctx := context.Background()

	t.Run("round-trips to its subject", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		token, _, err := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		require.NoError(t, err)
		subject, err := s.ResolveWritebackToken(ctx, token)
		require.NoError(t, err)
		assert.Equal(t, "user-wb", subject)
		assert.Regexp(t, regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`), token, "32 random bytes, unpadded base64url")
	})

	t.Run("never stored in a replayable form", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		token, name, _ := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		assert.NotContains(t, allRaw(f), token)
		assert.NotContains(t, name, token)
		sec := f.Get(ns, name)
		require.NotNil(t, sec)
		assert.Equal(t, hashToken(token), string(sec.Data["_recordKey"]), "only the hash is the record key")
		assert.Equal(t, "claude-writeback-grant", sec.Labels["aktis.ai/credential"])
	})

	t.Run("returns the backing object's name", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		_, name, _ := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		assert.Regexp(t, `^claude-writeback-grant-[0-9a-f]{16}$`, name)
		assert.NotNil(t, f.Get(ns, name))
	})

	t.Run("stops authorizing once the window has passed", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		token, _, _ := s.CreateWritebackToken(ctx, "user-wb", -time.Second)
		subject, _ := s.ResolveWritebackToken(ctx, token)
		assert.Empty(t, subject)
	})

	t.Run("expiry is enforced against the clock, not the object", func(t *testing.T) {
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		f := credstoretest.New()
		s, _ := NewK8sSecretStore(newKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, Now: func() time.Time { return now }})
		token, _, _ := s.CreateWritebackToken(ctx, "user-wb", 60*time.Second)
		now = now.Add(59 * time.Second)
		subject, _ := s.ResolveWritebackToken(ctx, token)
		assert.Equal(t, "user-wb", subject)
		now = now.Add(time.Second)
		subject, _ = s.ResolveWritebackToken(ctx, token)
		assert.Empty(t, subject, "exactly at expiresAt the grant is dead")
	})

	t.Run("unknown or empty is invalid", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		subject, _ := s.ResolveWritebackToken(ctx, "never-minted")
		assert.Empty(t, subject)
		subject, _ = s.ResolveWritebackToken(ctx, "")
		assert.Empty(t, subject)
	})

	t.Run("distinct per call", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		a, an, _ := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		b, bn, _ := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		assert.NotEqual(t, a, b)
		assert.NotEqual(t, an, bn)
	})

	t.Run("fails loudly when it cannot be persisted", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		f.FailNext("create", credstoretest.Forbidden("x"))
		_, _, err := s.CreateWritebackToken(ctx, "user-wb", 900*time.Second)
		assert.ErrorContains(t, err, "forbidden")
	})
}

func TestK8sStoreSweepExpiredWritebackTokens(t *testing.T) {
	ctx := context.Background()
	grantNames := func(f *credstoretest.Secrets) []string {
		var out []string
		for _, s := range f.All(ns) {
			if strings.HasPrefix(s.Name, "claude-writeback-grant-") {
				out = append(out, s.Name)
			}
		}
		return out
	}

	t.Run("deletes grants past their window plus the grace, and only those", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		oldTok, _, _ := s.CreateWritebackToken(ctx, "user-old", time.Minute)
		liveTok, liveName, _ := s.CreateWritebackToken(ctx, "user-live", 6*time.Hour)
		deleted, err := s.SweepExpiredWritebackTokens(ctx, time.Now().Add(2*time.Hour), time.Hour)
		require.NoError(t, err)
		assert.Equal(t, 1, deleted)
		assert.Equal(t, []string{liveName}, grantNames(f))
		subject, _ := s.ResolveWritebackToken(ctx, liveTok)
		assert.Equal(t, "user-live", subject)
		subject, _ = s.ResolveWritebackToken(ctx, oldTok)
		assert.Empty(t, subject)
	})

	t.Run("keeps a grant that expired within the grace", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		_, _, _ = s.CreateWritebackToken(ctx, "user-recent", time.Minute)
		deleted, _ := s.SweepExpiredWritebackTokens(ctx, time.Now().Add(30*time.Minute), time.Hour)
		assert.Zero(t, deleted)
		assert.Len(t, grantNames(f), 1)
	})

	t.Run("leaves Claude credentials alone", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "user-a", setupRec))
		_, _, _ = s.CreateWritebackToken(ctx, "user-a", time.Minute)
		deleted, _ := s.SweepExpiredWritebackTokens(ctx, time.Now().Add(2*time.Hour), time.Hour)
		assert.Equal(t, 1, deleted)
		got, _ := s.Get(ctx, "user-a", KindSetupToken)
		assert.Equal(t, setupRec.Token, got.Token)
	})

	t.Run("fails loudly when it cannot list", func(t *testing.T) {
		f := credstoretest.New()
		s := makeStore(t, f)
		f.FailNext("list", credstoretest.Forbidden(""))
		_, err := s.SweepExpiredWritebackTokens(ctx, time.Now(), time.Hour)
		assert.ErrorContains(t, err, "forbidden")
	})
}

func TestK8sStoreWaitForCompletion(t *testing.T) {
	ctx := context.Background()

	t.Run("already stored", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "user-1", setupRec))
		got, err := s.WaitForCompletion(ctx, "user-1", time.Second, KindSetupToken)
		require.NoError(t, err)
		assert.Equal(t, &setupRec, got)
		require.NoError(t, s.Set(ctx, "user-1", loginRec))
		got, _ = s.WaitForCompletion(ctx, "user-1", time.Second, KindLogin)
		assert.Equal(t, &loginRec, got)
	})

	t.Run("times out", func(t *testing.T) {
		got, err := makeStore(t, credstoretest.New()).WaitForCompletion(ctx, "nobody", 5*time.Millisecond, KindSetupToken)
		assert.NoError(t, err)
		assert.Nil(t, got)
	})

	for _, rec := range []Record{setupRec, loginRec} {
		t.Run("resolves once a concurrent "+string(rec.Kind)+" Set lands", func(t *testing.T) {
			s := makeStore(t, credstoretest.New())
			done := make(chan *Record, 1)
			go func() {
				got, _ := s.WaitForCompletion(ctx, "user-2", 10*time.Second, rec.Kind)
				done <- got
			}()
			time.Sleep(10 * time.Millisecond)
			require.NoError(t, s.Set(ctx, "user-2", rec))
			select {
			case got := <-done:
				assert.Equal(t, &rec, got)
			case <-time.After(5 * time.Second):
				t.Fatal("never resolved")
			}
		})
	}

	t.Run("a login waiter is not resolved by a setup-token Set", func(t *testing.T) {
		s := makeStore(t, credstoretest.New())
		done := make(chan *Record, 1)
		go func() {
			got, _ := s.WaitForCompletion(ctx, "user-3", 150*time.Millisecond, KindLogin)
			done <- got
		}()
		time.Sleep(10 * time.Millisecond)
		require.NoError(t, s.Set(ctx, "user-3", setupRec))
		assert.Nil(t, <-done)
	})
}
