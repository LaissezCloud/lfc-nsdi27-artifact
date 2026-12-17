package llmautoscaler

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

type ClientConfig struct {
	Endpoint      string
	Model         string
	MaxToolRounds int
	MaxTokens     int
	HTTPClient    *http.Client
}

type Client struct{ cfg ClientConfig }

func NewClient(cfg ClientConfig) *Client {
	if cfg.MaxToolRounds <= 0 {
		cfg.MaxToolRounds = 3
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 512
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 8 * time.Second}
	}
	return &Client{cfg: cfg}
}

type chatMessage struct {
	Role       string     `json:"role"`
	Content    any        `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
	// ReasoningContent is the model's thinking, split out by llama.cpp's
	// reasoning parser. It is logged by size only and never sent back.
	ReasoningContent string `json:"reasoning_content,omitempty"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatResponse struct {
	Choices []struct {
		Message      chatMessage `json:"message"`
		FinishReason string      `json:"finish_reason,omitempty"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

func (c *Client) Decide(ctx context.Context, snapshot Snapshot) (DecisionRecord, error) {
	started := time.Now()
	tools := NewFrozenTools(snapshot)
	hash, err := tools.SnapshotHash()
	if err != nil {
		return DecisionRecord{}, err
	}
	messages := []chatMessage{
		{Role: "system", Content: systemPrompt},
		{Role: "user", Content: fmt.Sprintf("Decide the live market plan for frozen snapshot sequence %d, profile %s. Use only the provided tools. The final action must be submit_market_plan.", snapshot.Sequence, snapshot.Workload.Profile)},
	}
	record := DecisionRecord{SnapshotHash: hash}
	readRounds := 0
	for {
		resp, err := c.complete(ctx, messages)
		if err != nil {
			return record, err
		}
		record.PromptTokens += resp.Usage.PromptTokens
		record.OutputTokens += resp.Usage.CompletionTokens
		if len(resp.Choices) != 1 {
			return record, errors.New("model returned no unique choice")
		}
		message := resp.Choices[0].Message
		if len(message.ToolCalls) == 0 {
			return record, errors.New("model did not call submit_market_plan")
		}
		messages = append(messages, message)
		finalSeen := false
		for _, call := range message.ToolCalls {
			record.ToolCalls++
			if call.Function.Name == "submit_market_plan" {
				if finalSeen || len(message.ToolCalls) != 1 {
					return record, errors.New("final plan must be the only tool call in its turn")
				}
				finalSeen = true
				if err := decodePlan(call.Function.Arguments, &record.Plan); err != nil {
					return record, fmt.Errorf("decode final plan: %w", err)
				}
				record.RawResponse = json.RawMessage(call.Function.Arguments)
				continue
			}
			if readRounds >= c.cfg.MaxToolRounds {
				return record, errors.New("model exceeded read-only tool round limit")
			}
			result, err := tools.Call(call.Function.Name, json.RawMessage(call.Function.Arguments))
			if err != nil {
				return record, err
			}
			record.Tools = append(record.Tools, ToolInvocation{Name: call.Function.Name, Result: append(json.RawMessage(nil), result...)})
			messages = append(messages, chatMessage{Role: "tool", ToolCallID: call.ID, Content: string(result)})
		}
		if finalSeen {
			record.Latency = time.Since(started)
			return record, nil
		}
		readRounds++
	}
}

func decodePlan(raw string, plan *MarketPlan) error {
	return decodeStrict(raw, plan)
}

func decodeStrict(raw string, v any) error {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return errors.New("trailing data in final plan")
	}
	return nil
}

// completionRequest is one chat completion with tools.
type completionRequest struct {
	Messages    []chatMessage
	Tools       []map[string]any
	ToolChoice  string
	MaxTokens   int
	Temperature float64
	Thinking    bool // Qwen3 hybrid reasoning (chat template enable_thinking)
}

func (c *Client) complete(ctx context.Context, messages []chatMessage) (chatResponse, error) {
	return c.completeWith(ctx, completionRequest{Messages: messages, Tools: ToolDefinitions(), ToolChoice: "auto", MaxTokens: c.cfg.MaxTokens})
}

func (c *Client) completeWith(ctx context.Context, r completionRequest) (chatResponse, error) {
	payload := map[string]any{
		"model": c.cfg.Model, "messages": r.Messages, "tools": r.Tools,
		"tool_choice": r.ToolChoice, "temperature": r.Temperature, "seed": 1, "max_tokens": r.MaxTokens,
		"chat_template_kwargs": map[string]any{"enable_thinking": r.Thinking},
		// llama.cpp reuses the KV cache for the stable prompt prefix.
		"cache_prompt": true,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return chatResponse{}, err
	}
	endpoint := strings.TrimRight(c.cfg.Endpoint, "/") + "/v1/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return chatResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.cfg.HTTPClient.Do(req)
	if err != nil {
		return chatResponse{}, fmt.Errorf("model request: %w", err)
	}
	defer resp.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return chatResponse{}, err
	}
	if resp.StatusCode/100 != 2 {
		return chatResponse{}, fmt.Errorf("model response %s: %s", resp.Status, responseBody)
	}
	var out chatResponse
	if err := json.Unmarshal(responseBody, &out); err != nil {
		return out, fmt.Errorf("decode model response: %w", err)
	}
	return out, nil
}

const systemPrompt = `You are the live LaissezCloud autoscaler for a Slurm-hosted workload simulation.
Choose limit-price buy bids and exact held nodes to sell. Optimize workload SLO and useful progress while respecting the budget.
All observations must come from the provided read-only tools and are frozen to one sequence. Never invent a node, type, price, or metric.
Do not sell protected, integrating, draining, or checkpoint-unsafe nodes. Account for outstanding actions and cold-start cost.
Existing held nodes remain held unless listed for sale. Existing bids absent from desired_bids will be cancelled.
When ready, call submit_market_plan exactly once. decision_id must be unique and should include the profile and snapshot sequence. Keep rationale concise; do not include private chain-of-thought.`
