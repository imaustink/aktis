package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// Why a structured completion produced no usable JSON. Each is a property of
// the answer, not a transport blip: the caller should not decode it, and
// re-sending the same request mostly gets the same result.
var (
	// ErrIncomplete: the answer was cut off at the output limit
	// (finish_reason "length"), so its JSON is truncated.
	ErrIncomplete = errors.New("the model's answer was cut off before it finished")
	// ErrRefused: the model declined the request (a structured-output refusal).
	ErrRefused = errors.New("the model declined to answer")
	// ErrFiltered: the provider withheld the answer (finish_reason "content_filter").
	ErrFiltered = errors.New("the provider's content filter withheld the answer")
	// ErrEmpty: a "successful" completion with no content at all.
	ErrEmpty = errors.New("the model returned an empty answer")
)

// ResponseSchema names a strict JSON schema for structured outputs.
type ResponseSchema struct {
	Name   string
	Schema json.RawMessage
}

type structuredRequest struct {
	Model          string         `json:"model"`
	Messages       []wireMessage  `json:"messages"`
	ResponseFormat responseFormat `json:"response_format"`
}

type responseFormat struct {
	Type       string     `json:"type"` // "json_schema"
	JSONSchema jsonSchema `json:"json_schema"`
}

type jsonSchema struct {
	Name   string          `json:"name"`
	Strict bool            `json:"strict"`
	Schema json.RawMessage `json:"schema"`
}

// CompleteJSON runs one chat completion constrained to the given schema and
// returns the raw JSON content for the caller to decode.
func (c *Client) CompleteJSON(ctx context.Context, messages []Message, schema ResponseSchema) (_ json.RawMessage, err error) {
	ctx, span := c.startGeneration(ctx, "chat", schema.Name)
	defer func() { endGeneration(span, err) }()

	body, err := json.Marshal(structuredRequest{
		Model:    c.model,
		Messages: wireMessages(messages),
		ResponseFormat: responseFormat{
			Type:       "json_schema",
			JSONSchema: jsonSchema{Name: schema.Name, Strict: true, Schema: schema.Schema},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal structured request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build structured request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("structured request: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read structured response: %w", err)
	}

	var parsed chatResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode structured response (status %d): %w", resp.StatusCode, err)
	}
	recordUsage(span, parsed)
	if resp.StatusCode != http.StatusOK {
		msg := string(raw)
		if parsed.Error != nil {
			msg = parsed.Error.Message
		}
		return nil, fmt.Errorf("structured completion (%s) returned %d: %s", schema.Name, resp.StatusCode, msg)
	}
	if len(parsed.Choices) == 0 {
		return nil, fmt.Errorf("structured completion (%s) returned no choices", schema.Name)
	}
	choice := parsed.Choices[0]
	if err := incompleteReason(choice.FinishReason, choice.Message.Refusal, choice.Message.Content); err != nil {
		return nil, fmt.Errorf("structured completion (%s): %w", schema.Name, err)
	}
	return json.RawMessage(choice.Message.Content), nil
}

// incompleteReason says why a structured answer can't be decoded, or nil when
// it is complete. Checked before decoding: a truncated or refused answer
// otherwise surfaces as a bare "unexpected end of JSON input".
func incompleteReason(finishReason, refusal, content string) error {
	switch {
	case refusal != "":
		return fmt.Errorf("%w: %s", ErrRefused, refusal)
	case finishReason == "length":
		return fmt.Errorf("%w (%d characters received)", ErrIncomplete, len(content))
	case finishReason == "content_filter":
		return ErrFiltered
	case content == "":
		return ErrEmpty
	}
	return nil
}
