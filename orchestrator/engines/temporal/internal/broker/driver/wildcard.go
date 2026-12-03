package driver

import "context"

// ListWildcard drives a wildcard corpus (Scope.All) across every provider the
// same way.
//
// It resolves the units the corpus covers — the Connection's allowedScopes
// when it caps them (carried as Scope.AllowedUnits), otherwise whatever the
// driver's enumerate returns — then fully lists each unit through the
// driver's own single-unit lister and concatenates, de-duplicated by resource
// id (one person, page or thread can sit in several units).
//
// The whole listing comes back in ONE page with no cursor: the per-unit
// cursors do not compose into one opaque incremental cursor, so a wildcard
// corpus re-lists in full each reconcile. That is correct rather than merely
// tolerable — the reconcile pass is the source of truth (ADR 0038 §4), and the
// sync worker dedupes unchanged chunks by content hash, so a full re-list
// re-embeds nothing that did not actually change.
//
// enumerate is called ONLY in the uncapped case, so a provider that cannot
// cheaply enumerate its units (Drive has no natural "every folder" query) can
// refuse there while still supporting a capped wildcard.
//
// A PRESENT cap is exhaustive, even when empty: a non-nil empty AllowedUnits
// means "no units", never "every unit". Only an ABSENT cap (nil) enumerates —
// treating an empty allowlist as unlimited would invert the operator's intent
// in the one direction that leaks (a whole account indexed).
func ListWildcard(
	ctx context.Context,
	scope Scope,
	creds Credentials,
	enumerate func(ctx context.Context, creds Credentials) ([]string, error),
	unitScope func(unit string) Scope,
	listUnit func(ctx context.Context, scope Scope, creds Credentials, since string) (ListPage, error),
) (ListPage, error) {
	units := scope.AllowedUnits
	if units == nil {
		var err error
		if units, err = enumerate(ctx, creds); err != nil {
			return ListPage{}, err
		}
	}

	seen := map[string]bool{}
	resources := []ResourceRef{}
	for _, unit := range units {
		cursor := ""
		for {
			page, err := listUnit(ctx, unitScope(unit), creds, cursor)
			if err != nil {
				return ListPage{}, err
			}
			for _, ref := range page.Resources {
				if seen[ref.ID] {
					continue
				}
				seen[ref.ID] = true
				resources = append(resources, ref)
			}
			cursor = page.Cursor
			if cursor == "" {
				break
			}
		}
	}
	return ListPage{Resources: resources}, nil
}
