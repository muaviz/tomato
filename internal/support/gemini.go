package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const ToolGetOrderStatus = "get_order_status"

type GeminiClient struct {
	baseURL    string
	model      string
	apiKey     string
	httpClient *http.Client
}

func NewGeminiClient(baseURL, model, apiKey string, timeout time.Duration) *GeminiClient {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &GeminiClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		model:      model,
		apiKey:     apiKey,
		httpClient: &http.Client{Timeout: timeout},
	}
}

func (c *GeminiClient) Configured() bool {
	return c != nil && strings.TrimSpace(c.apiKey) != ""
}

type geminiRequest struct {
	SystemInstruction *geminiContent   `json:"systemInstruction,omitempty"`
	Contents          []geminiContent  `json:"contents"`
	Tools             []geminiTool     `json:"tools,omitempty"`
	GenerationConfig  *geminiGenConfig `json:"generationConfig,omitempty"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string                  `json:"text,omitempty"`
	Thought          bool                    `json:"thought,omitempty"`
	ThoughtSignature string                  `json:"thoughtSignature,omitempty"`
	FunctionCall     *geminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *geminiFunctionResponse `json:"functionResponse,omitempty"`
}

type geminiFunctionCall struct {
	Name string         `json:"name"`
	Args map[string]any `json:"args,omitempty"`
}

type geminiFunctionResponse struct {
	Name     string         `json:"name"`
	Response map[string]any `json:"response"`
}

type geminiTool struct {
	FunctionDeclarations []geminiFuncDecl `json:"functionDeclarations"`
}

type geminiFuncDecl struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type geminiGenConfig struct {
	Temperature      float64        `json:"temperature,omitempty"`
	ResponseMimeType string         `json:"responseMimeType,omitempty"`
	ResponseSchema   map[string]any `json:"responseSchema,omitempty"`
}

type geminiResponse struct {
	Candidates []struct {
		Content geminiContent `json:"content"`
	} `json:"candidates"`
}

type groundedOutput struct {
	Answer              string `json:"answer"`
	ReportedStatus      string `json:"reported_status"`
	ReportedDelayReason string `json:"reported_delay_reason"`
}

// AskGrounded runs a 2-turn Gemini tool-calling flow using x-goog-api-key.
// It rejects any response that skips the tool call or disagrees with the real status/delay_reason.
func (c *GeminiClient) AskGrounded(
	ctx context.Context,
	orderID string,
	question string,
	runTool func(ctx context.Context) (facts map[string]any, expectedStatus string, expectedDelay string, err error),
) (string, error) {
	if !c.Configured() {
		return "", errors.New("gemini api key not configured")
	}

	sysPrompt := &geminiContent{
		Parts: []geminiPart{{
			Text: "You are Tomato Live order support. Always call get_order_status before answering. " +
				"Never invent, guess, or alter any order status, ETA, or delay reason. Only state facts returned by the tool.",
		}},
	}

	userTurn := geminiContent{
		Role:  "user",
		Parts: []geminiPart{{Text: fmt.Sprintf("Order ID: %s\nCustomer question: %s", orderID, question)}},
	}

	// Turn 1: declare get_order_status tool.
	turn1Req := geminiRequest{
		SystemInstruction: sysPrompt,
		Contents:          []geminiContent{userTurn},
		Tools: []geminiTool{{
			FunctionDeclarations: []geminiFuncDecl{{
				Name:        ToolGetOrderStatus,
				Description: "Fetch authoritative status, ETA, rider availability, timestamps, and ops delay classification for an order.",
				Parameters: map[string]any{
					"type": "OBJECT",
					"properties": map[string]any{
						"order_id": map[string]any{"type": "STRING", "description": "UUID of the order"},
					},
					"required": []string{"order_id"},
				},
			}},
		}},
	}

	resp1, err := c.generate(ctx, turn1Req)
	if err != nil {
		return "", err
	}
	if len(resp1.Candidates) == 0 {
		return "", errors.New("gemini returned no candidates on turn 1")
	}

	var call *geminiFunctionCall
	for _, p := range resp1.Candidates[0].Content.Parts {
		if p.FunctionCall != nil && p.FunctionCall.Name == ToolGetOrderStatus {
			call = p.FunctionCall
			break
		}
	}
	if call == nil {
		return "", errors.New("gemini did not call get_order_status")
	}

	// Ignore any order_id supplied by the model; always execute against the pre-authorized request order.
	// Compare Turn-2 output against the fresh status/delay returned by the tool, never a stale pre-LLM snapshot.
	facts, expectedStatus, expectedDelay, err := runTool(ctx)
	if err != nil {
		return "", err
	}

	modelTurn := resp1.Candidates[0].Content
	if modelTurn.Role == "" {
		modelTurn.Role = "model"
	}
	toolTurn := geminiContent{
		Role: "user",
		Parts: []geminiPart{{
			FunctionResponse: &geminiFunctionResponse{
				Name:     ToolGetOrderStatus,
				Response: facts,
			},
		}},
	}

	// Turn 2: require structured JSON so grounding checks exact reported_status / reported_delay_reason
	// without false positives on natural English like "not yet DELIVERED".
	turn2Req := geminiRequest{
		SystemInstruction: sysPrompt,
		Contents:          []geminiContent{userTurn, modelTurn, toolTurn},
		GenerationConfig: &geminiGenConfig{
			Temperature:      0.1,
			ResponseMimeType: "application/json",
			ResponseSchema: map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"answer":                map[string]any{"type": "STRING"},
					"reported_status":       map[string]any{"type": "STRING"},
					"reported_delay_reason": map[string]any{"type": "STRING"},
				},
				"required": []string{"answer", "reported_status", "reported_delay_reason"},
			},
		},
	}

	resp2, err := c.generate(ctx, turn2Req)
	if err != nil {
		return "", err
	}
	if len(resp2.Candidates) == 0 {
		return "", errors.New("gemini returned no candidates on turn 2")
	}

	var text string
	for _, p := range resp2.Candidates[0].Content.Parts {
		if !p.Thought && strings.TrimSpace(p.Text) != "" {
			text = p.Text
			break
		}
	}
	if text == "" {
		return "", errors.New("gemini returned empty text on turn 2")
	}

	var out groundedOutput
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return "", fmt.Errorf("decode gemini structured output: %w", err)
	}
	if strings.TrimSpace(out.Answer) == "" {
		return "", errors.New("gemini returned empty answer")
	}
	if out.ReportedStatus != expectedStatus || out.ReportedDelayReason != expectedDelay {
		return "", fmt.Errorf("grounding check failed: got status=%q delay=%q, want status=%q delay=%q",
			out.ReportedStatus, out.ReportedDelayReason, expectedStatus, expectedDelay)
	}
	return strings.TrimSpace(out.Answer), nil
}

func (c *GeminiClient) generate(ctx context.Context, body geminiRequest) (*geminiResponse, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	endpoint := fmt.Sprintf("%s/models/%s:generateContent", c.baseURL, c.model)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", c.apiKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("gemini status %d", resp.StatusCode)
	}
	var parsed geminiResponse
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return nil, fmt.Errorf("decode gemini response: %w", err)
	}
	return &parsed, nil
}
