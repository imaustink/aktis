package eventsources

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func secret(name string, data map[string]string) *corev1.Secret {
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}, Data: map[string][]byte{}}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	return s
}

func countGets(client *fake.Clientset) int {
	n := 0
	for _, a := range client.Actions() {
		if a.GetVerb() == "get" && a.GetResource().Resource == "secrets" {
			n++
		}
	}
	return n
}

func TestSecretKeyReader(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(0, 0)
	now := t0
	client := fake.NewSimpleClientset(secret("s", map[string]string{"token": "one", "empty": ""}))
	reader := NewSecretKeyReader(client.CoreV1(), "ns", SecretKeyReaderOptions{
		TTL: time.Second, MinRefreshInterval: 100 * time.Millisecond, Now: func() time.Time { return now },
	})
	get := func(name, key string, refresh bool) (string, bool) { return reader.Get(ctx, name, key, refresh) }

	v, ok := get("s", "token", false)
	assert.True(t, ok)
	assert.Equal(t, "one", v)

	_, err := client.CoreV1().Secrets("ns").Update(ctx, secret("s", map[string]string{"token": "two"}), metav1.UpdateOptions{})
	require.NoError(t, err)
	v, _ = get("s", "token", false)
	assert.Equal(t, "one", v, "cached")
	v, _ = get("s", "token", true)
	assert.Equal(t, "one", v, "too soon to force a refresh")

	now = t0.Add(150 * time.Millisecond)
	v, ok = get("s", "token", true)
	assert.True(t, ok)
	assert.Equal(t, "two", v)

	_, ok = get("s", "nokey", false)
	assert.False(t, ok, "a missing key is missing")
	_, ok = get("missing", "token", false)
	assert.False(t, ok, "a missing Secret is missing")

	// Expiry re-reads.
	before := countGets(client)
	now = t0.Add(2 * time.Second)
	v, _ = get("s", "token", false)
	assert.Equal(t, "two", v)
	assert.Equal(t, before+1, countGets(client))
}

func TestSecretKeyReaderEmptyValueIsMissing(t *testing.T) {
	client := fake.NewSimpleClientset(secret("s", map[string]string{"empty": ""}))
	reader := NewSecretKeyReader(client.CoreV1(), "ns", SecretKeyReaderOptions{})
	_, ok := reader.Get(context.Background(), "s", "empty", false)
	assert.False(t, ok, "never an empty secret")
}

func TestSecretKeyReaderCachesMissesBriefly(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(0, 0)
	now := t0
	client := fake.NewSimpleClientset()
	reader := NewSecretKeyReader(client.CoreV1(), "ns", SecretKeyReaderOptions{
		NegativeTTL: 5 * time.Second, Now: func() time.Time { return now },
	})
	for range 10 {
		_, ok := reader.Get(ctx, "s", "k", false)
		assert.False(t, ok)
	}
	assert.Equal(t, 1, countGets(client), "a flood of unsigned requests is one API read")

	_, err := client.CoreV1().Secrets("ns").Create(ctx, secret("s", map[string]string{"k": "v"}), metav1.CreateOptions{})
	require.NoError(t, err)
	now = t0.Add(6 * time.Second)
	v, ok := reader.Get(ctx, "s", "k", false)
	assert.True(t, ok, "creating the Secret takes effect after the negative TTL")
	assert.Equal(t, "v", v)
}

func TestSecretKeyReaderDoesNotCacheTransientFailures(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset(secret("s", map[string]string{"k": "v"}))
	fail := true
	client.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, errors.New("apiserver unavailable")
		}
		return false, nil, nil
	})
	reader := NewSecretKeyReader(client.CoreV1(), "ns", SecretKeyReaderOptions{})
	_, ok := reader.Get(ctx, "s", "k", false)
	assert.False(t, ok, "fails closed")
	fail = false
	v, ok := reader.Get(ctx, "s", "k", false)
	assert.True(t, ok, "the failure was not pinned for the negative TTL")
	assert.Equal(t, "v", v)
}
