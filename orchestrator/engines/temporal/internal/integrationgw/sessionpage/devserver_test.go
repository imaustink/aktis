package sessionpage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
)

// The Temporal store against a real dev server (the `temporal` CLI on PATH,
// else one the SDK downloads): what it relies on is the server's --
// signal-with-start, an update refused by a workflow that does not exist,
// queries.
//
// CAPTURE_SESSION_PAGE_HISTORY=1 rewrites testdata/histories/session-page.json,
// which TestReplaysCommittedHistory holds the workflow to. Only for a new
// path, never to make the replay pass: gate a change with GetVersion.

var (
	devServerOnce sync.Once
	devServer     *testsuite.DevServer
	devClient     client.Client
	devServerErr  error
	quietLogger   = sdklog.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
)

func TestMain(m *testing.M) {
	code := m.Run()
	if devClient != nil {
		devClient.Close()
	}
	if devServer != nil {
		_ = devServer.Stop()
	}
	os.Exit(code)
}

func devServerClient(t *testing.T) client.Client {
	t.Helper()
	if testing.Short() {
		t.Skip("needs a Temporal dev server")
	}
	devServerOnce.Do(func() {
		opts := testsuite.DevServerOptions{LogLevel: "error", ClientOptions: &client.Options{Logger: quietLogger}}
		if path, err := exec.LookPath("temporal"); err == nil {
			opts.ExistingPath = path
		}
		devServer, devServerErr = testsuite.StartDevServer(context.Background(), opts)
		if devServerErr == nil {
			devClient, devServerErr = client.Dial(client.Options{HostPort: devServer.FrontendHostPort(), Logger: quietLogger})
		}
	})
	require.NoError(t, devServerErr, "start a Temporal dev server")
	return devClient
}

// temporalStore is a store on its own task queue, with a worker serving it.
func temporalStore(t *testing.T) *TemporalStore {
	t.Helper()
	c := devServerClient(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	queue := "session-pages-" + hex.EncodeToString(b[:])
	w := worker.New(c, queue, worker.Options{})
	RegisterWorkflow(w)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return &TemporalStore{Client: c, TaskQueue: queue, Logf: t.Logf}
}

func TestTemporalStore(t *testing.T) {
	storeContract(t, func(t *testing.T) Store { return temporalStore(t) })
}

func TestTemporalStoreRefusesForgedTokens(t *testing.T) {
	s := temporalStore(t)
	ctx := context.Background()
	e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
	require.NotEmpty(t, e.Token)

	_, ok := s.GetByToken(ctx, TokenFor("github:acme/widgets#1", "guess"))
	assert.False(t, ok, "the right session, the wrong secret")
	_, ok = s.GetByToken(ctx, TokenFor("github:acme/widgets#1", ""))
	assert.False(t, ok)
	_, ok = s.GetByToken(ctx, "!!!."+e.Token)
	assert.False(t, ok)
	_, ok = s.GetByToken(ctx, TokenFor("github:acme/widgets#2", e.Token[len(e.Token)-43:]))
	assert.False(t, ok, "a secret belongs to its own page")
}

func TestTemporalStoreExpiredPageIsGone(t *testing.T) {
	defer func(d time.Duration) { PageIdleTimeout = d }(PageIdleTimeout)
	PageIdleTimeout = time.Second
	s := temporalStore(t)
	ctx := context.Background()
	e := s.GetOrCreate(ctx, "s", widgets)
	require.Eventually(t, func() bool {
		_, ok := s.GetByToken(ctx, e.Token)
		return !ok
	}, 10*time.Second, 100*time.Millisecond)
	_, ok := s.AddTurn(ctx, "s", "too late")
	assert.False(t, ok)

	again := s.GetOrCreate(ctx, "s", widgets)
	assert.NotEqual(t, e.Token, again.Token, "a new page has a new token")
}

// TestCaptureHistory records a page through a turn and its expiry.
func TestCaptureHistory(t *testing.T) {
	if os.Getenv("CAPTURE_SESSION_PAGE_HISTORY") == "" {
		t.Skip("set CAPTURE_SESSION_PAGE_HISTORY=1 to re-record testdata/histories")
	}
	defer func(d time.Duration) { PageIdleTimeout = d }(PageIdleTimeout)
	PageIdleTimeout = 2 * time.Second
	s := temporalStore(t)
	ctx := context.Background()
	e := s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
	s.GetOrCreate(ctx, "github:acme/widgets#1", widgets)
	added, ok := s.AddTurn(ctx, e.SessionID, "do the thing")
	require.True(t, ok)
	s.CompleteTurn(ctx, e.SessionID, added.TurnIndex, Outcome{Status: TurnSucceeded, Result: "done"})
	id := PageID(s.TaskQueue, e.SessionID)
	require.NoError(t, s.Client.(client.Client).GetWorkflow(ctx, id, "").Get(ctx, nil))

	iter := devClient.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		history.Events = append(history.Events, event)
	}
	raw, err := protojson.MarshalOptions{Indent: " "}.Marshal(history)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join("testdata", "histories"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join("testdata", "histories", "session-page.json"), append(raw, '\n'), 0o644))
}

// A page lives for weeks: a change to the commands it issues must keep the
// old path behind workflow.GetVersion.
func TestReplaysCommittedHistory(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "histories", "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, file := range files {
		replayer := worker.NewWorkflowReplayer()
		RegisterWorkflow(replayer)
		require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(quietLogger, file), file)
	}
}
