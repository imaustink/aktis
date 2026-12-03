package confluence

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// fakeConfluenceEnv carries the origin of the fake Confluence that
// e2e/specs/fake-confluence-fidelity.e2e.ts runs out of the manifest the
// cluster deploys (e2e/manifests/fake-confluence.yaml). TestE2EFakeConfluence*
// drive the REAL driver against it: every cluster spec that indexes a corpus
// rests on that fake answering what this driver actually asks, and a fake that
// has drifted turns those specs green over a fiction. Without the variable
// these tests skip.
const fakeConfluenceEnv = "E2E_FAKE_CONFLUENCE_ORIGIN"

// The fixture's credentials and tenant (see the manifest).
const (
	fakeService     = "e2e-service-token"
	fakeUserFull    = "e2e-user-full"
	fakeUserLimited = "e2e-user-limited"
	fakeCloudID     = "e2e-cloud-id"
	fakeSite        = "https://fake.atlassian.net/wiki"
)

var alpha = driver.Scope{Space: "ALPHA"}

func fakeConfluence(t *testing.T) *Driver {
	t.Helper()
	origin := os.Getenv(fakeConfluenceEnv)
	if origin == "" {
		t.Skipf("%s not set: run by e2e/specs/fake-confluence-fidelity.e2e.ts", fakeConfluenceEnv)
	}
	d, err := New(Options{GatewayOrigin: origin, CloudID: fakeCloudID, SiteBaseURL: fakeSite})
	require.NoError(t, err)
	return d
}

func TestE2EFakeConfluenceIngestion(t *testing.T) {
	d := fakeConfluence(t)

	t.Run("lists a space's pages", func(t *testing.T) {
		page, err := d.List(ctx, alpha, service(fakeService), "")
		require.NoError(t, err)
		// Both Alpha pages, including the one a limited user cannot read:
		// ingestion deliberately ignores permissions, which is what makes the
		// probe load-bearing.
		assert.ElementsMatch(t, []string{"101", "102"}, refIDs(page.Resources))
	})

	t.Run("fetches a page as prose, with macro configuration stripped", func(t *testing.T) {
		doc, err := d.Fetch(ctx, alpha, service(fakeService), "101")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Deploys run from the release branch.")
		// A panel's background colour embedded as though a client wrote it.
		assert.NotContains(t, doc.Markdown, "E3FCEF")
	})

	t.Run("carries a citation a person can open", func(t *testing.T) {
		page, err := d.List(ctx, alpha, service(fakeService), "")
		require.NoError(t, err)
		require.NotEmpty(t, page.Resources, "list returned nothing to check a citation on")
		// Built from the configured SITE, never the API host.
		assert.Contains(t, page.Resources[0].URL, "https://fake.atlassian.net/wiki/spaces/")
		assert.NotContains(t, page.Resources[0].URL, "127.0.0.1")
	})

	t.Run("mirrors page 102's restriction and leaves 101 permissive", func(t *testing.T) {
		page, err := d.List(ctx, alpha, service(fakeService), "")
		require.NoError(t, err)
		for _, ref := range page.Resources {
			require.NotNil(t, ref.ACL)
			if ref.ID == "102" {
				assert.Equal(t, []string{"user:full-access-account"}, ref.ACL.Principals)
			} else {
				assert.True(t, ref.ACL.Permissive, ref.ID)
			}
		}
	})

	t.Run("refuses a page outside the corpus's space", func(t *testing.T) {
		// 201 exists and the credential can read it; it is simply not in ALPHA.
		_, err := d.Fetch(ctx, alpha, service(fakeService), "201")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

func TestE2EFakeConfluenceProbe(t *testing.T) {
	d := fakeConfluence(t)

	t.Run("allows a page the caller can see", func(t *testing.T) {
		result, err := d.Probe(ctx, alpha, user(fakeUserLimited), "101")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
		assert.Equal(t, "Alpha Runbook", result.Title)
	})

	t.Run("refuses a page the caller cannot see, though it IS indexed", func(t *testing.T) {
		// The whole reason the probe exists.
		_, err := d.Probe(ctx, alpha, user(fakeUserLimited), "102")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("allows the same page for a caller who can", func(t *testing.T) {
		// The refusal above is about identity, not a broken or missing page.
		result, err := d.Probe(ctx, alpha, user(fakeUserFull), "102")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
		assert.Equal(t, "Alpha Incident Postmortem", result.Title)
	})

	t.Run("refuses the service credential outright", func(t *testing.T) {
		_, err := d.Probe(ctx, alpha, service(fakeService), "101")
		assert.ErrorContains(t, err, "delegated token")
	})
}

func TestE2EFakeConfluenceSearch(t *testing.T) {
	d := fakeConfluence(t)

	t.Run("is bounded to the corpus's space", func(t *testing.T) {
		hits, err := d.SearchAsUser(ctx, user(fakeUserFull), alpha, "deploys", 10)
		require.NoError(t, err)
		assert.NotEmpty(t, hits)
		// 201 also contains "deploys" and belongs to another client.
		assert.NotContains(t, hitIDs(hits), "201")
	})

	t.Run("is bounded by the caller as well as the space", func(t *testing.T) {
		full, err := d.SearchAsUser(ctx, user(fakeUserFull), alpha, "outage", 10)
		require.NoError(t, err)
		limited, err := d.SearchAsUser(ctx, user(fakeUserLimited), alpha, "outage", 10)
		require.NoError(t, err)
		assert.Contains(t, hitIDs(full), "102")
		assert.NotContains(t, hitIDs(limited), "102")
	})

	t.Run("strips the highlight sentinels Confluence wraps matches in", func(t *testing.T) {
		hits, err := d.SearchAsUser(ctx, user(fakeUserFull), alpha, "deploys", 10)
		require.NoError(t, err)
		require.NotEmpty(t, hits, "search returned nothing to check an excerpt on")
		assert.NotContains(t, hits[0].Excerpt, "@@@hl@@@")
	})

	t.Run("answers a structured query inside the space", func(t *testing.T) {
		result, err := d.QueryAsUser(ctx, user(fakeUserFull), alpha, driver.SourceQuery{Text: "deploys"})
		require.NoError(t, err)
		assert.NotEmpty(t, result.Hits)
		assert.NotContains(t, hitIDs(result.Hits), "201")
	})
}

func TestE2EFakeConfluenceUserRead(t *testing.T) {
	d := fakeConfluence(t)

	t.Run("reads a page the caller can see", func(t *testing.T) {
		doc, err := d.ReadAsUser(ctx, user(fakeUserLimited), "101")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Roll back with the previous image tag.")
	})

	t.Run("reads OUTSIDE the corpus scope, bounded only by identity", func(t *testing.T) {
		// A citation leads out of the indexed space, and the caller's own
		// token is what bounds this read (ADR 0040).
		doc, err := d.ReadAsUser(ctx, user(fakeUserLimited), "201")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "two approvers")
	})

	t.Run("still refuses a page the caller cannot see", func(t *testing.T) {
		_, err := d.ReadAsUser(ctx, user(fakeUserLimited), "102")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

func refIDs(refs []driver.ResourceRef) []string {
	ids := make([]string, len(refs))
	for i, r := range refs {
		ids[i] = r.ID
	}
	return ids
}

func hitIDs(hits []driver.SearchHit) []string {
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = strings.TrimSpace(h.ID)
	}
	return ids
}
