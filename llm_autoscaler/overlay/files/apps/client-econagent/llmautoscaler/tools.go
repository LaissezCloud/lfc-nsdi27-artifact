package llmautoscaler

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type FrozenTools struct {
	snapshot Snapshot
}

func NewFrozenTools(snapshot Snapshot) *FrozenTools {
	// JSON round-tripping also copies nested maps and slices; callers cannot
	// mutate tool results by retaining references to the source snapshot.
	raw, _ := json.Marshal(snapshot)
	var frozen Snapshot
	_ = json.Unmarshal(raw, &frozen)
	return &FrozenTools{snapshot: frozen}
}

func (t *FrozenTools) SnapshotHash() (string, error) {
	b, err := json.Marshal(t.snapshot)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func (t *FrozenTools) Call(name string, _ json.RawMessage) (json.RawMessage, error) {
	var value any
	switch name {
	case "get_workload":
		value = t.snapshot.Workload
	case "get_budget":
		value = t.snapshot.Budget
	case "list_nodes":
		value = t.snapshot.Nodes
	case "get_pending_actions":
		value = t.snapshot.Pending
	case "get_market":
		value = t.snapshot.Market
	case "get_performance_profiles":
		value = t.snapshot.Profiles
	default:
		return nil, fmt.Errorf("unknown read-only tool %q", name)
	}
	return json.Marshal(value)
}

func ToolDefinitions() []map[string]any {
	read := func(name, description string) map[string]any {
		return map[string]any{"type": "function", "function": map[string]any{
			"name": name, "description": description,
			"parameters": map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false},
		}}
	}
	tools := []map[string]any{
		read("get_workload", "Read the frozen workload phase, SLO, progress and throughput metrics."),
		read("get_budget", "Read the authoritative frozen budget envelope and spending limits."),
		read("list_nodes", "List exact held nodes and whether each is safe to sell."),
		read("get_pending_actions", "Read outstanding bids, integrations and drains."),
		read("get_market", "Read best bid and ask quotes from the frozen market snapshot."),
		read("get_performance_profiles", "Read profiled throughput, topology and cold-start metrics."),
	}
	tools = append(tools, map[string]any{"type": "function", "function": map[string]any{
		"name": "submit_market_plan", "description": "Return the final complete market plan. Call exactly once after gathering enough evidence.",
		"parameters": planSchema(),
	}})
	return tools
}

func planSchema() map[string]any {
	return map[string]any{
		"type": "object", "additionalProperties": false,
		"required": []string{"decision_id", "snapshot_sequence", "desired_bids", "sell_node_ids", "rationale", "diagnostics"},
		"properties": map[string]any{
			"decision_id":       map[string]any{"type": "string", "minLength": 1, "maxLength": 128},
			"snapshot_sequence": map[string]any{"type": "integer", "minimum": 0},
			"desired_bids": map[string]any{"type": "array", "items": map[string]any{
				"type": "object", "additionalProperties": false, "required": []string{"selector", "count", "unit_price", "currency"},
				"properties": map[string]any{
					"selector": map[string]any{"type": "object", "additionalProperties": false, "required": []string{"type", "topology"}, "properties": map[string]any{
						"type": map[string]any{"type": "string"}, "topology": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
					}},
					"count": map[string]any{"type": "integer", "minimum": 1}, "unit_price": map[string]any{"type": "number", "minimum": 0.01}, "currency": map[string]any{"type": "string"},
				},
			}},
			"sell_node_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "uniqueItems": true},
			"rationale":     map[string]any{"type": "string", "maxLength": 1024},
			"diagnostics":   map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "number"}},
		},
	}
}
