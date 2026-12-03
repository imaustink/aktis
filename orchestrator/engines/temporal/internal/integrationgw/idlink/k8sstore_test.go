package idlink

import (
	"context"
	"crypto/rand"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore/credstoretest"
)

const ns = "controller-agent"

func testKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, 32)
	_, err := rand.Read(k)
	require.NoError(t, err)
	return k
}

func makeK8sStore(t *testing.T, f *credstoretest.Secrets) *K8sSecretStore {
	t.Helper()
	s, err := NewK8sSecretStore(testKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, PollInterval: 20 * time.Millisecond, Logf: (&logSink{}).logf})
	require.NoError(t, err)
	return s
}

func TestK8sStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := makeK8sStore(t, credstoretest.New())
	cred := LinkedCredential{
		GithubLogin:      "octocat",
		Token:            "gho_supersecret",
		ExpiresAt:        "2026-07-20T12:00:00.000Z",
		RefreshToken:     "ghr_alsosecret",
		RefreshExpiresAt: "2027-01-01T00:00:00.000Z",
	}
	require.NoError(t, s.Set(ctx, "github", "user-123", cred))
	got, err := s.Get(ctx, "github", "user-123")
	require.NoError(t, err)
	assert.Equal(t, &cred, got)

	got, err = s.Get(ctx, "github", "nobody")
	assert.NoError(t, err)
	assert.Nil(t, got)
}

func TestK8sStoreNeverStoresThePlaintextToken(t *testing.T) {
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	require.NoError(t, s.Set(context.Background(), "github", "user-456", LinkedCredential{
		GithubLogin: "octocat", Token: "gho_supersecret", ExpiresAt: "2026-07-20T12:00:00.000Z", RefreshToken: "ghr_alsosecret",
	}))
	name, err := f.OnlyName(ns)
	require.NoError(t, err)
	raw := f.Raw(ns, name)
	assert.NotContains(t, raw, "gho_supersecret")
	assert.NotContains(t, raw, "ghr_alsosecret")
}

// The login is what ADR 0031's principal resolution reads, and it must be
// readable WITHOUT the encryption key.
func TestK8sStoreLeavesNonSecretFieldsPlaintextWithTSNamesAndLabels(t *testing.T) {
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	require.NoError(t, s.Set(context.Background(), "github", "github:imaustink", LinkedCredential{
		GithubLogin: "octocat", Token: "gho_x", ExpiresAt: "2026-07-20T12:00:00.000Z", AccountID: "acc:123",
	}))
	// Same name the TS store computed, so existing links are found again.
	secret := f.Get(ns, "identity-link-github-a83a7df5363dd640")
	require.NotNil(t, secret)
	assert.Equal(t, "octocat", string(secret.Data["githubLogin"]))
	assert.Equal(t, "acc:123", string(secret.Data["accountId"]))
	assert.Equal(t, "2026-07-20T12:00:00.000Z", string(secret.Data["expiresAt"]))
	_, hasRefresh := secret.Data["refreshToken"]
	assert.False(t, hasRefresh, "an absent refresh token is omitted, not written empty")
	assert.Equal(t, map[string]string{
		"aktis.ai/credential": "identity-link",
		"aktis.ai/provider":   "github",
		"aktis.ai/subject":    "github-imaustink",
		AccountIDLabel:        AccountIDLabelValue("acc:123"),
	}, secret.Labels)
}

// A record written by the TypeScript gateway (same key, same packing) reads.
func TestK8sStoreReadsATypeScriptWrittenRecord(t *testing.T) {
	f := credstoretest.New()
	key := testKey(t)
	s, err := NewK8sSecretStore(key, K8sStoreOptions{Client: f.Client(), Namespace: ns})
	require.NoError(t, err)
	enc, err := credstore.EncryptField(key, "gho_legacy")
	require.NoError(t, err)
	require.NoError(t, f.Put(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "identity-link-github-a83a7df5363dd640", Namespace: ns},
		Data:       map[string][]byte{"githubLogin": []byte("octocat"), "expiresAt": []byte("x"), "token": []byte(enc), "_recordKey": []byte("github:imaustink")},
	}))
	got, err := s.Get(context.Background(), "github", "github:imaustink")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "gho_legacy", got.Token)
	assert.Empty(t, got.RefreshToken)
}

func TestK8sStoreRejectsAMalformedKey(t *testing.T) {
	_, err := NewK8sSecretStore(make([]byte, 16), K8sStoreOptions{Namespace: ns})
	assert.Error(t, err)
}

func TestK8sStoreReplacesInPlaceAndKeepsProvidersApart(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	require.NoError(t, s.Set(ctx, "github", "u", LinkedCredential{Token: "one"}))
	require.NoError(t, s.Set(ctx, "github", "u", LinkedCredential{Token: "two"}))
	got, _ := s.Get(ctx, "github", "u")
	assert.Equal(t, "two", got.Token)
	assert.Len(t, f.All(ns), 1)

	require.NoError(t, s.Set(ctx, "atlassian", "u", LinkedCredential{Token: "atl"}))
	gh, _ := s.Get(ctx, "github", "u")
	atl, _ := s.Get(ctx, "atlassian", "u")
	assert.Equal(t, "two", gh.Token)
	assert.Equal(t, "atl", atl.Token)
	assert.Len(t, f.All(ns), 2)
}

func TestK8sStoreDegradesToAMissWhenTheAPIServerFails(t *testing.T) {
	f := credstoretest.New()
	sink := &logSink{}
	s, _ := NewK8sSecretStore(testKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, Logf: sink.logf})
	f.FailNext("get", apierrors.NewInternalError(assert.AnError))
	got, err := s.Get(context.Background(), "github", "user-1")
	assert.NoError(t, err)
	assert.Nil(t, got)
	assert.Len(t, sink.all(), 1)
}

func TestK8sStoreDeletePropagatesFailures(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	require.NoError(t, s.Set(ctx, "github", "u", LinkedCredential{Token: "t"}))
	f.FailNext("delete", credstoretest.Forbidden("x"))
	assert.Error(t, s.Delete(ctx, "github", "u"))
	require.NoError(t, s.Delete(ctx, "github", "u"))
	got, _ := s.Get(ctx, "github", "u")
	assert.Nil(t, got)
	assert.NoError(t, s.Delete(ctx, "github", "u"), "already gone is a success")
}

func TestK8sStoreWaitForCompletion(t *testing.T) {
	ctx := context.Background()
	cred := LinkedCredential{GithubLogin: "octocat", Token: "gho_supersecret", ExpiresAt: "2026-07-20T12:00:00.000Z"}

	t.Run("already stored", func(t *testing.T) {
		s := makeK8sStore(t, credstoretest.New())
		require.NoError(t, s.Set(ctx, "github", "user-1", cred))
		got, err := s.WaitForCompletion(ctx, "github", "user-1", time.Second)
		require.NoError(t, err)
		assert.Equal(t, &cred, got)
	})

	t.Run("times out", func(t *testing.T) {
		got, err := makeK8sStore(t, credstoretest.New()).WaitForCompletion(ctx, "github", "nobody", 5*time.Millisecond)
		assert.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("resolves once a concurrent Set lands, promptly", func(t *testing.T) {
		s := makeK8sStore(t, credstoretest.New())
		started := time.Now()
		done := make(chan *LinkedCredential, 1)
		go func() {
			got, _ := s.WaitForCompletion(ctx, "github", "user-2", time.Minute)
			done <- got
		}()
		time.Sleep(10 * time.Millisecond)
		require.NoError(t, s.Set(ctx, "github", "user-2", cred))
		select {
		case got := <-done:
			assert.Equal(t, &cred, got)
		case <-time.After(5 * time.Second):
			t.Fatal("wait never resolved")
		}
		assert.Less(t, time.Since(started), 2*time.Second)
	})
}

// docs/adr/0049 §5: a webhook sender resolves to every subject holding a link
// for their immutable account id -- by label, never by login.
func TestK8sStoreFindSubjectsByAccount(t *testing.T) {
	ctx := context.Background()
	s := makeK8sStore(t, credstoretest.New())
	cred := func(login, accountID string) LinkedCredential {
		return LinkedCredential{GithubLogin: login, Token: "gho_x", ExpiresAt: "2026-07-20T12:00:00.000Z", AccountID: accountID}
	}
	require.NoError(t, s.Set(ctx, "github", "openwebui:alice", cred("alice", "583231")))
	require.NoError(t, s.Set(ctx, "github", "openwebui:alice-laptop", cred("alice", "583231")))
	// Same LOGIN, different account: a re-registered name must not match.
	require.NoError(t, s.Set(ctx, "github", "openwebui:mallory", cred("alice", "999")))
	// Linked before account ids were recorded: unresolvable until backfilled.
	require.NoError(t, s.Set(ctx, "github", "openwebui:legacy", cred("alice", "")))

	got, err := s.FindSubjectsByAccount(ctx, "github", "583231")
	require.NoError(t, err)
	sort.Strings(got)
	assert.Equal(t, []string{"openwebui:alice", "openwebui:alice-laptop"}, got)
	got, _ = s.FindSubjectsByAccount(ctx, "github", "999")
	assert.Equal(t, []string{"openwebui:mallory"}, got)
	got, _ = s.FindSubjectsByAccount(ctx, "github", "424242")
	assert.Equal(t, []string{}, got)
	got, _ = s.FindSubjectsByAccount(ctx, "atlassian", "583231")
	assert.Equal(t, []string{}, got, "scoped to the provider")
	got, _ = s.FindSubjectsByAccount(ctx, "github", "")
	assert.Equal(t, []string{}, got)
}

// A label hash collision must not resolve the wrong subject: the plaintext
// field is re-checked.
func TestK8sStoreFindSubjectsRechecksThePlaintextAccountID(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	require.NoError(t, f.Put(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "identity-link-github-0000000000000000", Namespace: ns, Labels: map[string]string{
			"aktis.ai/credential": "identity-link", "aktis.ai/provider": "github", AccountIDLabel: AccountIDLabelValue("583231"),
		}},
		Data: map[string][]byte{"accountId": []byte("someone-else"), "token": []byte("x"), "_recordKey": []byte("openwebui:collide")},
	}))
	got, err := s.FindSubjectsByAccount(ctx, "github", "583231")
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestK8sStoreFindSubjectsPropagatesAListFailure(t *testing.T) {
	f := credstoretest.New()
	s := makeK8sStore(t, f)
	f.FailNext("list", apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "", assert.AnError))
	_, err := s.FindSubjectsByAccount(context.Background(), "github", "1")
	assert.Error(t, err)
}

func TestProviderSlug(t *testing.T) {
	assert.Equal(t, "github", providerSlug("github"))
	assert.Equal(t, "my-idp", providerSlug("My_IdP!"))
	assert.Equal(t, "provider", providerSlug("!!!"))
}
