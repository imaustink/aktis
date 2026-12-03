package credstore_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore/credstoretest"
)

const ns = "controller-agent"

func makeStore(f *credstoretest.Secrets) *credstore.RecordStore {
	return credstore.NewRecordStore(credstore.Options{
		Client:       f.Client(),
		Namespace:    ns,
		NamePrefix:   "identity-link-github",
		KeyLabel:     "aktis.ai/subject",
		CommonLabels: map[string]string{"aktis.ai/credential": "identity-link"},
		// Production polls every 5s. The interval's value is not what these
		// tests are about -- that it converges at all without a watch event is.
		PollInterval: 20 * time.Millisecond,
	})
}

var nameRE = regexp.MustCompile(`^identity-link-github-[0-9a-f]{16}$`)

func TestNameForMakesIllegalKeysLegal(t *testing.T) {
	// `openwebui:1234` and a 300-character IdP sub are both real record keys
	// and neither is a legal Secret name; unhashed, every write would 422.
	s := makeStore(credstoretest.New())
	assert.Regexp(t, nameRE, s.NameFor("openwebui:1234"))
	assert.Regexp(t, nameRE, s.NameFor("oidc:"+strings.Repeat("x", 400)))
	assert.Equal(t, s.NameFor("github:imaustink"), s.NameFor("github:imaustink"))
	assert.NotEqual(t, s.NameFor("github:imaustink"), s.NameFor("openwebui:1234"))
}

// The TS gateway computed `<prefix>-<sha256(key) hex>[:16]`; existing Secrets
// are only found again if this is byte-identical.
func TestNameForMatchesTypeScript(t *testing.T) {
	s := makeStore(credstoretest.New())
	// node -e 'console.log(require("crypto").createHash("sha256").update("github:imaustink").digest("hex").slice(0,16))'
	assert.Equal(t, "identity-link-github-a83a7df5363dd640", s.NameFor("github:imaustink"))
}

func TestRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := makeStore(credstoretest.New())
	fields := map[string]string{"token": "abc", "expiresAt": "2026-07-20T12:00:00.000Z"}
	require.NoError(t, s.Put(ctx, "github:imaustink", fields, nil))
	got, err := s.Get(ctx, "github:imaustink")
	require.NoError(t, err)
	assert.Equal(t, fields, got)

	got, err = s.Get(ctx, "nobody")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestPutUpdatesViaReplaceRatherThanASecondCreate(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "first"}, nil))
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "second"}, nil))
	got, err := s.Get(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"token": "second"}, got)
	// Create is ATTEMPTED on both writes; the second 409s and becomes an
	// update. That extra attempt is the deliberate cost of not needing a
	// read-before-write.
	assert.Equal(t, 2, f.CountCalls("create"))
	assert.Equal(t, 1, f.CountCalls("update"))
}

func TestLabelsAndLosslessKey(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "openwebui:1234", map[string]string{"token": "abc"},
		map[string]string{"aktis.ai/account-id": "42", "aktis.ai/credential": "overridden?"}))
	stored := f.All(ns)
	require.Len(t, stored, 1)
	assert.Equal(t, "openwebui-1234", stored[0].Labels["aktis.ai/subject"])
	// commonLabels win over a caller's extra labels.
	assert.Equal(t, "identity-link", stored[0].Labels["aktis.ai/credential"])
	assert.Equal(t, "42", stored[0].Labels["aktis.ai/account-id"])
	// The label is lossy; the exact key is recorded in data...
	assert.Equal(t, "openwebui:1234", string(stored[0].Data[credstore.RecordKeyField]))
	// ...and kept out of what the store returns.
	got, err := s.Get(ctx, "openwebui:1234")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"token": "abc"}, got)
}

func TestSanitizeLabelValue(t *testing.T) {
	assert.Equal(t, "openwebui-1234", credstore.SanitizeLabelValue("openwebui:1234"))
	assert.Equal(t, "a.b_c-d", credstore.SanitizeLabelValue("--a.b_c-d--"))
	assert.Equal(t, "unknown", credstore.SanitizeLabelValue(":::"))
	long := credstore.SanitizeLabelValue(strings.Repeat("a", 62) + "-b")
	assert.Equal(t, strings.Repeat("a", 62), long, "truncated at 63, then trailing non-alphanumerics trimmed")
}

func TestDelete(t *testing.T) {
	ctx := context.Background()
	s := makeStore(credstoretest.New())
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "abc"}, nil))
	require.NoError(t, s.Delete(ctx, "k"))
	got, err := s.Get(ctx, "k")
	require.NoError(t, err)
	assert.Nil(t, got)
	require.NoError(t, s.Delete(ctx, "k"), "deleting a missing record is a success")
}

// A store that swallowed every read failure as a miss would make an
// API-server blip indistinguishable from "this user never linked", and ADR
// 0031's pre-flight acts on that answer by prompting for a link someone
// already completed.
func TestNon404ReadFailurePropagates(t *testing.T) {
	f := credstoretest.New()
	f.FailNext("get", credstoretest.Forbidden("x"))
	_, err := makeStore(f).Get(context.Background(), "k")
	require.ErrorContains(t, err, "forbidden")
}

func TestNon409WriteFailureIsNotRetriedAsReplace(t *testing.T) {
	f := credstoretest.New()
	f.FailNext("create", credstoretest.Forbidden("x"))
	err := makeStore(f).Put(context.Background(), "k", map[string]string{"token": "abc"}, nil)
	require.ErrorContains(t, err, "forbidden")
	assert.Equal(t, 0, f.CountCalls("update"))
}

func TestNon404DeleteFailurePropagates(t *testing.T) {
	f := credstoretest.New()
	f.FailNext("delete", credstoretest.Forbidden("x"))
	require.Error(t, makeStore(f).Delete(context.Background(), "k"))
}

func TestEmptyRecordReadsAsAbsent(t *testing.T) {
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, f.Put(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.NameFor("k"), Namespace: ns}}))
	got, err := s.Get(context.Background(), "k")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestErrorClassification(t *testing.T) {
	assert.True(t, credstore.IsNotFound(credstoretest.NotFound("x")))
	assert.True(t, credstore.IsNotFound(fmt.Errorf("wrapped: %w", credstoretest.NotFound("x"))))
	assert.False(t, credstore.IsNotFound(credstoretest.Forbidden("x")))
	assert.False(t, credstore.IsNotFound(nil))
	assert.False(t, credstore.IsNotFound(errors.New("not found")), "only the API server's 404, not a message")
	assert.True(t, credstore.IsConflict(credstoretest.AlreadyExists("x")))
	assert.False(t, credstore.IsConflict(credstoretest.NotFound("x")))
}

func TestWaitForResolvesImmediatelyWhenPresent(t *testing.T) {
	ctx := context.Background()
	s := makeStore(credstoretest.New())
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "abc"}, nil))
	assert.Equal(t, map[string]string{"token": "abc"}, s.WaitFor(ctx, "k", time.Second))
}

func TestWaitForTimesOut(t *testing.T) {
	assert.Nil(t, makeStore(credstoretest.New()).WaitFor(context.Background(), "nobody", 5*time.Millisecond))
}

// The behaviour a pending identity link depends on: the user finishes in
// their browser, the write lands, and the waiting turn continues promptly
// rather than sitting out the full flow expiry.
func TestWaitForResolvesPromptlyOnAWatchEvent(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := credstore.NewRecordStore(credstore.Options{
		Client: f.Client(), Namespace: ns, NamePrefix: "identity-link-github", KeyLabel: "aktis.ai/subject",
		PollInterval: time.Hour, // only the watch can resolve this in time
	})
	started := time.Now()
	done := make(chan map[string]string)
	go func() { done <- s.WaitFor(ctx, "k", time.Minute) }()
	require.Eventually(t, func() bool { return f.CountCalls("watch") > 0 }, time.Second, time.Millisecond)
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "abc"}, nil))
	select {
	case got := <-done:
		assert.Equal(t, map[string]string{"token": "abc"}, got)
		assert.Less(t, time.Since(started), time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("WaitFor did not resolve on the watch event")
	}
	assert.Contains(t, f.Calls(), "watch:metadata.name="+s.NameFor("k"), "watch is filtered by name server-side")
}

func TestWaitForResolvesOnThePollAloneWithoutAWatch(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	f.FailWatch(errors.New("watch unavailable"))
	s := makeStore(f)
	done := make(chan map[string]string)
	go func() { done <- s.WaitFor(ctx, "k", time.Minute) }()
	time.Sleep(10 * time.Millisecond)
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "abc"}, nil))
	select {
	case got := <-done:
		assert.Equal(t, map[string]string{"token": "abc"}, got)
	case <-time.After(5 * time.Second):
		t.Fatal("WaitFor did not resolve by polling")
	}
}

func TestWaitForStopsItsWatchOnceSettled(t *testing.T) {
	f := credstoretest.New()
	fw := watch.NewFake()
	f.PrependWatchReactor("secrets", func(k8stesting.Action) (bool, watch.Interface, error) { return true, fw, nil })
	assert.Nil(t, makeStore(f).WaitFor(context.Background(), "k", 30*time.Millisecond))
	assert.True(t, fw.IsStopped(), "the watch connection must not leak")
}

func TestWaitForIgnoresFailedProbes(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "abc"}, nil))
	f.FailNext("get", credstoretest.Forbidden("x")) // the immediate read fails; a later probe finds it
	assert.Equal(t, map[string]string{"token": "abc"}, s.WaitFor(ctx, "k", 5*time.Second))
}

func TestListScopedByLabelSelector(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "github:alice", map[string]string{"token": "a"}, nil))
	require.NoError(t, s.Put(ctx, "openwebui:1234", map[string]string{"token": "b"}, nil))
	// A record of a DIFFERENT type in the same namespace must not be returned.
	other := credstore.NewRecordStore(credstore.Options{
		Client: f.Client(), Namespace: ns, NamePrefix: "claude-auth-login", KeyLabel: "aktis.ai/subject",
		CommonLabels: map[string]string{"aktis.ai/credential": "claude-auth"},
	})
	require.NoError(t, other.Put(ctx, "github:bob", map[string]string{"credentialsJson": "{}"}, nil))

	records, err := s.List(ctx, nil)
	require.NoError(t, err)
	var keys []string
	for _, r := range records {
		keys = append(keys, r.Key)
		_, has := r.Fields[credstore.RecordKeyField]
		assert.False(t, has, "bookkeeping field stripped")
		if r.Key == "github:alice" {
			assert.Equal(t, "a", r.Fields["token"])
		}
	}
	sort.Strings(keys)
	assert.Equal(t, []string{"github:alice", "openwebui:1234"}, keys)
	assert.Contains(t, f.Calls(), "list:aktis.ai/credential=identity-link")
}

func TestListByExtraLabels(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "github:alice", map[string]string{"token": "a"}, map[string]string{"aktis.ai/account-id": "1"}))
	require.NoError(t, s.Put(ctx, "github:bob", map[string]string{"token": "b"}, map[string]string{"aktis.ai/account-id": "2"}))
	records, err := s.List(ctx, map[string]string{"aktis.ai/account-id": "2"})
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "github:bob", records[0].Key)
}

// The name is a one-way hash: a record without its plaintext key cannot be
// attributed, and acting on an unattributable credential is worse than
// leaving it alone.
func TestListSkipsUnattributableRecords(t *testing.T) {
	f := credstoretest.New()
	require.NoError(t, f.Put(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "identity-link-github-deadbeefdeadbeef", Namespace: ns,
			Labels: map[string]string{"aktis.ai/credential": "identity-link"}},
		Data: map[string][]byte{"token": []byte("orphan")},
	}))
	records, err := makeStore(f).List(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, records)
}

func TestListFailurePropagates(t *testing.T) {
	f := credstoretest.New()
	f.FailNext("list", credstoretest.Forbidden("x"))
	_, err := makeStore(f).List(context.Background(), nil)
	require.ErrorContains(t, err, "forbidden")
}

func TestFakeOnlyNameAndRaw(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	s := makeStore(f)
	require.NoError(t, s.Put(ctx, "k", map[string]string{"token": "sealed"}, nil))
	name, err := f.OnlyName(ns)
	require.NoError(t, err)
	assert.Equal(t, s.NameFor("k"), name)
	assert.Contains(t, f.Raw(ns, name), "token=sealed")
}
