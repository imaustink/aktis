package driver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
)

// The provider-neutral half of UserQuerier: validating an untrusted query,
// and the defaults every driver must agree on.
//
// Shared rather than re-derived per driver because the defaults ARE the
// contract — "no text means newest first" answered differently by two
// providers would make one merged answer disagree with itself.

const (
	QueryDefaultLimit = 10
	QueryMaxLimit     = 25
)

// Sorts a query may ask for.
const (
	SortRelevance = "relevance"
	SortNewest    = "newest"
	SortOldest    = "oldest"
)

var (
	stringFields = []string{"text", "title", "author", "after", "before", "type"}
	knownFields  = map[string]bool{
		"text": true, "title": true, "author": true, "after": true, "before": true, "type": true,
		"sort": true, "limit": true,
	}
	datePattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
)

// QueryValidationError means the caller's query is malformed — a 400, not an
// answer from the source.
type QueryValidationError struct{ Message string }

func (e *QueryValidationError) Error() string { return e.Message }

func invalid(format string, args ...any) error {
	return &QueryValidationError{Message: fmt.Sprintf(format, args...)}
}

// IsCalendarDate reports whether value is a real calendar date in YYYY-MM-DD
// form; "2026-02-30" is not one.
func IsCalendarDate(value string) bool {
	if !datePattern.MatchString(value) {
		return false
	}
	_, err := time.Parse("2006-01-02", value)
	return err == nil
}

// ParseSourceQuery validates an untrusted JSON request body into a
// SourceQuery. An empty (or all-whitespace) body is the empty query.
//
// Strict on purpose. An unknown field is rejected rather than ignored, for
// the same reason a driver refuses a filter it cannot apply: a caller who sent
// `space: "OTHER"` and got an answer would believe it had been honoured.
// `null` is read as absent — tool-calling models send it for "not set".
func ParseSourceQuery(body []byte) (SourceQuery, error) {
	var query SourceQuery
	if len(bytes.TrimSpace(body)) == 0 {
		return query, nil
	}
	keys, raw, err := decodeObject(body)
	if err != nil {
		return query, err
	}

	var unknown []string
	for _, key := range keys {
		if !knownFields[key] {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		return query, invalid("unknown query field(s): %s", strings.Join(unknown, ", "))
	}

	set := map[string]*string{
		"text": &query.Text, "title": &query.Title, "author": &query.Author,
		"after": &query.After, "before": &query.Before, "type": &query.Type,
	}
	for _, field := range stringFields {
		value, present := raw[field]
		if !present || isNull(value) {
			continue
		}
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			return query, invalid("%s must be a string", field)
		}
		*set[field] = s
	}

	for _, field := range []string{"after", "before"} {
		if value := strings.TrimSpace(*set[field]); value != "" && !IsCalendarDate(value) {
			return query, invalid("%s must be a date in YYYY-MM-DD form", field)
		}
	}

	if value, present := raw["sort"]; present && !isNull(value) {
		var s string
		if err := json.Unmarshal(value, &s); err != nil || (s != SortRelevance && s != SortNewest && s != SortOldest) {
			return query, invalid("sort must be one of: relevance, newest, oldest")
		}
		query.Sort = s
	}

	if value, present := raw["limit"]; present && !isNull(value) {
		var decoded any
		dec := json.NewDecoder(bytes.NewReader(value))
		dec.UseNumber()
		if err := dec.Decode(&decoded); err != nil {
			return query, invalid("limit must be a positive integer")
		}
		// A JSON number only: "5" is a string, however numeric it looks.
		n, isNumber := decoded.(json.Number)
		if !isNumber {
			return query, invalid("limit must be a positive integer")
		}
		f, err := n.Float64()
		if err != nil || f <= 0 || f != math.Trunc(f) || f > math.MaxInt32 {
			return query, invalid("limit must be a positive integer")
		}
		query.Limit = int(f)
	}

	return query, nil
}

// decodeObject reads a top-level JSON object, keeping its keys in document
// order (so an "unknown field" message names them as sent). Anything but an
// object is a QueryValidationError, as is malformed JSON.
func decodeObject(body []byte) ([]string, map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		if !json.Valid(trimmed) {
			return nil, nil, invalid("query body is not valid JSON")
		}
		return nil, nil, invalid("query body must be a JSON object")
	}
	raw := map[string]json.RawMessage{}
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, nil, invalid("query body is not valid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var keys []string
	seen := map[string]bool{}
	if _, err := dec.Token(); err != nil { // '{'
		return nil, nil, invalid("query body is not valid JSON")
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, nil, invalid("query body is not valid JSON")
		}
		key, _ := tok.(string)
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, nil, invalid("query body is not valid JSON")
		}
	}
	return keys, raw, nil
}

func isNull(raw json.RawMessage) bool {
	return string(bytes.TrimSpace(raw)) == "null"
}

// ResolvedQuery is a query with every default applied, as drivers consume it.
// Empty strings mean absent.
type ResolvedQuery struct {
	Text   string
	Title  string
	Author string
	After  string
	Before string
	Type   string
	Sort   string
	Limit  int
}

// ResolveQuery applies the contract's defaults: strings trimmed (blank means
// absent), type lower-cased, dates checked, sort and limit resolved.
//
// Drivers call this rather than trusting the route to have validated, because
// a driver is also called directly — and a date that reaches a query language
// unchecked is an injection, not a typo.
func ResolveQuery(query SourceQuery) (ResolvedQuery, error) {
	resolved := ResolvedQuery{
		Text:   strings.TrimSpace(query.Text),
		Title:  strings.TrimSpace(query.Title),
		Author: strings.TrimSpace(query.Author),
		After:  strings.TrimSpace(query.After),
		Before: strings.TrimSpace(query.Before),
		Type:   strings.ToLower(strings.TrimSpace(query.Type)),
		Sort:   SortNewest,
		Limit:  QueryDefaultLimit,
	}

	for _, check := range []struct{ field, value string }{{"after", resolved.After}, {"before", resolved.Before}} {
		if field, value := check.field, check.value; value != "" && !IsCalendarDate(value) {
			quoted, _ := json.Marshal(value)
			return ResolvedQuery{}, invalid("%s must be a date in YYYY-MM-DD form, got %s", field, quoted)
		}
	}

	// "relevance" means nothing without words to be relevant to.
	requested := query.Sort
	if requested == "" {
		requested = SortNewest
		if resolved.Text != "" {
			requested = SortRelevance
		}
	}
	if requested == SortRelevance && resolved.Text == "" {
		requested = SortNewest
	}
	resolved.Sort = requested

	if query.Limit >= 1 {
		resolved.Limit = min(query.Limit, QueryMaxLimit)
	}
	return resolved, nil
}
