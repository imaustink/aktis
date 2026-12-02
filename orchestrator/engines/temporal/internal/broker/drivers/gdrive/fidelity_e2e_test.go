package gdrive_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/gdrive"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
)

// The fake Drive (e2e/manifests/fake-gdrive.yaml), driven by the REAL Drive
// driver. e2e/specs/fake-gdrive-fidelity.e2e.ts starts the fake out of the
// manifest the cluster deploys and runs these with FAKE_GDRIVE_ORIGIN set,
// requiring each to PASS; everywhere else they skip.
//
// Every behaviour pinned here was found broken against a live Drive, and each
// failed the same way: the corpus quietly held less than it claimed —
// listing one level of a recursive corpus, skipping every shortcut, keying a
// shortcut on its own version, dropping PDFs entirely.

const (
	fakeService     = "e2e-gdrive-service"
	fakeUserFull    = "e2e-gdrive-user-full"
	fakeUserLimited = "e2e-gdrive-user-limited"
)

var root = driver.Scope{FolderID: "FROOT"}

func fakeDrive(t *testing.T) *gdrive.Driver {
	t.Helper()
	origin := os.Getenv("FAKE_GDRIVE_ORIGIN")
	if origin == "" {
		t.Skip("run by e2e/specs/fake-gdrive-fidelity.e2e.ts (FAKE_GDRIVE_ORIGIN)")
	}
	return gdrive.New(gdrive.Options{APIOrigin: origin, Logf: t.Logf})
}

func listedIDs(t *testing.T, d *gdrive.Driver) []string {
	t.Helper()
	page, err := d.List(context.Background(), root, driver.Credentials{Service: fakeService}, "")
	require.NoError(t, err)
	var ids []string
	for _, r := range page.Resources {
		ids = append(ids, r.ID)
	}
	return ids
}

func TestE2EFakeGDriveListing(t *testing.T) {
	d := fakeDrive(t)
	ctx := context.Background()

	t.Run("reaches files in a SUBFOLDER, not just direct children", func(t *testing.T) {
		assert.Contains(t, listedIDs(t, d), "nested1")
	})

	t.Run("indexes a shortcut to a document", func(t *testing.T) {
		assert.Contains(t, listedIDs(t, d), "short1")
	})

	t.Run("keeps the SHORTCUT's id, because that is what lives in the folder", func(t *testing.T) {
		assert.NotContains(t, listedIDs(t, d), "target1")
	})

	t.Run("takes the TARGET's version, so an edit is noticed", func(t *testing.T) {
		page, err := d.List(ctx, root, driver.Credentials{Service: fakeService}, "")
		require.NoError(t, err)
		var version string
		for _, r := range page.Resources {
			if r.ID == "short1" {
				version = r.Version
			}
		}
		assert.Equal(t, "9", version)
	})

	t.Run("does not index a shortcut to something unindexable", func(t *testing.T) {
		assert.NotContains(t, listedIDs(t, d), "short2")
	})

	t.Run("leaves another folder's files alone", func(t *testing.T) {
		assert.NotContains(t, listedIDs(t, d), "other1")
	})
}

func TestE2EFakeGDriveFetching(t *testing.T) {
	d := fakeDrive(t)
	ctx := context.Background()
	svc := driver.Credentials{Service: fakeService}

	t.Run("exports a Google-native document", func(t *testing.T) {
		doc, err := d.Fetch(ctx, root, svc, "doc1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "release branch")
		assert.Empty(t, doc.Extraction)
	})

	t.Run("reads a shortcut's TARGET, not the shortcut", func(t *testing.T) {
		doc, err := d.Fetch(ctx, root, svc, "short1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Notes from the weekly sync")
	})

	t.Run("refuses a file outside the corpus's folder", func(t *testing.T) {
		// Enforced by walking the parent chain, since the query cannot express it.
		_, err := d.Fetch(ctx, root, svc, "other1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

// TestE2EFakeGDrivePDF extracts the fake's REAL PDF through the production
// extractor, poppler's pdftotext. Unlike the rest it needs that binary on
// PATH (the broker image installs poppler-utils): a missing one FAILS here
// rather than skipping, because a skipped extraction check would let the spec
// pass while checking nothing.
func TestE2EFakeGDrivePDF(t *testing.T) {
	d := fakeDrive(t)
	if _, err := exec.LookPath("pdftotext"); err != nil {
		t.Fatal("pdftotext is not on PATH: install poppler (macOS: brew install poppler; Debian/Ubuntu: apt-get install poppler-utils)")
	}

	doc, err := d.Fetch(context.Background(), root, driver.Credentials{Service: fakeService}, "pdf1")
	require.NoError(t, err)
	assert.Contains(t, doc.Markdown, "Statement of Work")
	// The phrase alone proves nothing: a PDF's content stream holds it in
	// plain view, so a RAW download contains it too. The structure is what
	// only a parser removes.
	for _, raw := range []string{"%PDF", "endstream", "/MediaBox"} {
		assert.NotContains(t, doc.Markdown, raw)
	}
	assert.Equal(t, extract.PDFVersion, doc.Extraction)
}

func TestE2EFakeGDriveProbe(t *testing.T) {
	d := fakeDrive(t)
	ctx := context.Background()

	t.Run("allows a file this caller can open", func(t *testing.T) {
		result, err := d.Probe(ctx, root, driver.Credentials{Delegated: fakeUserLimited}, "doc1")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("refuses a file this caller cannot, though the corpus indexed it", func(t *testing.T) {
		_, err := d.Probe(ctx, root, driver.Credentials{Delegated: fakeUserLimited}, "secret1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("allows that same file for a caller who can", func(t *testing.T) {
		// Without this the refusal above passes equally when the file is
		// simply broken.
		result, err := d.Probe(ctx, root, driver.Credentials{Delegated: fakeUserFull}, "secret1")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("refuses the service credential outright", func(t *testing.T) {
		_, err := d.Probe(ctx, root, driver.Credentials{Service: fakeService}, "doc1")
		assert.ErrorContains(t, err, "delegated token")
	})
}

func TestE2EFakeGDriveLiveLookup(t *testing.T) {
	d := fakeDrive(t)
	ctx := context.Background()
	search := func(t *testing.T, token, words string) []string {
		t.Helper()
		hits, err := d.SearchAsUser(ctx, driver.Credentials{Delegated: token}, root, words, 10)
		require.NoError(t, err)
		ids := []string{}
		for _, h := range hits {
			ids = append(ids, h.ID)
		}
		return ids
	}

	t.Run("is bounded to the corpus's folder", func(t *testing.T) {
		// "Deploys" appears in another client's folder too.
		ids := search(t, fakeUserFull, "deploys")
		assert.NotEmpty(t, ids)
		assert.NotContains(t, ids, "other1")
	})

	t.Run("reaches a nested file, which the query alone cannot express", func(t *testing.T) {
		assert.Contains(t, search(t, fakeUserFull, "nested"), "nested1")
	})

	t.Run("is bounded by the caller as well as the folder", func(t *testing.T) {
		assert.Contains(t, search(t, fakeUserFull, "rates"), "secret1")
		assert.NotContains(t, search(t, fakeUserLimited, "rates"), "secret1")
	})
}

func TestE2EFakeGDriveUserRead(t *testing.T) {
	d := fakeDrive(t)
	ctx := context.Background()

	t.Run("reads OUTSIDE the corpus scope, bounded only by identity", func(t *testing.T) {
		// Deliberate: a citation leads out of the indexed folder, and the
		// caller's own token is what bounds this (docs/adr/0040).
		doc, err := d.ReadAsUser(ctx, driver.Credentials{Delegated: fakeUserLimited}, "other1")
		require.NoError(t, err)
		assert.True(t, strings.Contains(doc.Markdown, "somebody else"), doc.Markdown)
	})

	t.Run("still refuses a file the caller cannot open", func(t *testing.T) {
		_, err := d.ReadAsUser(ctx, driver.Credentials{Delegated: fakeUserLimited}, "secret1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}
