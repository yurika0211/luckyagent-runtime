package openui

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateActionPayloadBoundsAndJSON(t *testing.T) {
	validCases := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "omitted", payload: nil},
		{name: "object", payload: json.RawMessage(`{"step":2,"ok":true}`)},
		{name: "array", payload: json.RawMessage(`[1,"two",false]`)},
		{name: "max_bytes_exact", payload: json.RawMessage(`"` + strings.Repeat("a", maxOpenUIActionPayloadBytes-2) + `"`)},
	}
	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			err := ValidateAction(Action{
				TreeID:    "tree-1",
				WidgetID:  "widget-1",
				ActionID:  "submit",
				Operation: "submit",
				Payload:   tc.payload,
				Values:    map[string]any{"choice": "a"},
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	invalidCases := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "whitespace_only", payload: json.RawMessage("   \n\t ")},
		{name: "corrupt_json", payload: json.RawMessage(`{"broken":`)},
		{name: "plain_text", payload: json.RawMessage(`not-json`)},
		{name: "exceeds_max_bytes", payload: json.RawMessage(`"` + strings.Repeat("a", maxOpenUIActionPayloadBytes-1) + `"`)},
		{name: "exceeds_max_bytes_whitespace", payload: bytes.Repeat([]byte(" "), maxOpenUIActionPayloadBytes+1)},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := ValidateAction(Action{
				TreeID:   "tree-1",
				WidgetID: "widget-1",
				ActionID: "submit",
				Payload:  tc.payload,
			})
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestValidateActionHtmlAndWebWidgetAndChartPreservation(t *testing.T) {
	// Html/WebWidget actions with ActionID, Operation, Payload, Values
	if err := ValidateAction(Action{
		TreeID:    "t1",
		WidgetID:  "web-1",
		ActionID:  "state.save",
		Operation: "click",
		Payload:   json.RawMessage(`{"selected":"b"}`),
		Values:    map[string]any{"filter": "recent"},
	}); err != nil {
		t.Fatalf("expected widget action to pass, got %v", err)
	}

	if err := ValidateAction(Action{
		TreeID:    "t1",
		WidgetID:  "web-2",
		ActionID:  "apply_filter",
		Operation: "apply",
		Payload:   json.RawMessage(`{"rows":10}`),
	}); err != nil {
		t.Fatalf("expected widget action with action_id+payload+apply to pass, got %v", err)
	}

	if err := ValidateAction(Action{
		TreeID:    "t1",
		WidgetID:  "web-3",
		Operation: "state_change",
		Values:    map[string]any{"tab": "overview"},
	}); err != nil {
		t.Fatalf("expected widget custom operation to pass, got %v", err)
	}

	// Chart validation preserved
	if err := ValidateAction(Action{
		TreeID:        "t1",
		WidgetID:      "chart-1",
		ChartID:       "c1",
		SchemaVersion: 1,
		DataVersion:   2,
		Operation:     "apply",
		Payload:       json.RawMessage(`{"param":1}`),
	}); err != nil {
		t.Fatalf("expected valid chart action with payload to pass, got %v", err)
	}

	for _, tc := range []struct {
		name   string
		action Action
	}{
		{name: "operation_apply_without_chart_or_widget_fields", action: Action{TreeID: "t1", WidgetID: "w1", Operation: "apply"}},
		{name: "operation_observe_without_chart_or_widget_fields", action: Action{TreeID: "t1", WidgetID: "w1", Operation: "observe"}},
		{name: "operation_apply_null_payload_without_chart_id", action: Action{TreeID: "t1", WidgetID: "w1", Operation: "apply", Payload: json.RawMessage("null")}},
		{name: "operation_observe_null_payload_without_chart_id", action: Action{TreeID: "t1", WidgetID: "w1", Operation: "observe", Payload: json.RawMessage("  null \n")}},
		{name: "schema_version_without_chart_id", action: Action{TreeID: "t1", WidgetID: "w1", SchemaVersion: 1, ActionID: "x"}},
		{name: "data_version_without_chart_id", action: Action{TreeID: "t1", WidgetID: "w1", DataVersion: 1, Payload: json.RawMessage(`{}`)}},
		{name: "chart_missing_versions", action: Action{TreeID: "t1", WidgetID: "w1", ChartID: "c1", Operation: "apply"}},
		{name: "chart_invalid_operation", action: Action{TreeID: "t1", WidgetID: "w1", ChartID: "c1", SchemaVersion: 1, DataVersion: 1, Operation: "click"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateAction(tc.action); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestActionPayloadJSONRoundTrip(t *testing.T) {
	in := Action{
		TreeID:    "tree-9",
		WidgetID:  "html-1",
		ActionID:  "save",
		Operation: "submit",
		Payload:   json.RawMessage(`{"nested":{"k":"v"}}`),
		Values:    map[string]any{"count": float64(3)},
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Action
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if err := ValidateAction(out); err != nil {
		t.Fatalf("round-tripped action invalid: %v", err)
	}
	if string(out.Payload) != `{"nested":{"k":"v"}}` {
		t.Fatalf("unexpected payload %s", string(out.Payload))
	}
}

func TestFilterAndValidateDeltaPreservesHtmlAndWebWidgetProps(t *testing.T) {
	bodyFields := []string{"html", "markup", "source", "content"}
	for _, nodeType := range []string{"Html", "WebWidget"} {
		for _, bodyField := range bodyFields {
			t.Run(nodeType+"/"+bodyField, func(t *testing.T) {
				payload := map[string]any{
					"tree_id": "t-web",
					"state":   StateComplete,
					"nodes": []map[string]any{{
						"id":   "w-1",
						"type": nodeType,
						"props": map[string]any{
							bodyField:               "<div>interactive</div>",
							"initial_state":         map[string]any{"step": 1},
							"state":                 map[string]any{"step": 2, "ready": true},
							"allow_external_images": true,
							"allow_actions":         true,
							"height":                420,
						},
					}},
				}
				raw, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				delta, dropped, err := ValidateDelta(raw)
				if err != nil {
					t.Fatal(err)
				}
				if len(dropped) != 0 || len(delta.Nodes) != 1 {
					t.Fatalf("unexpected result: kept=%d dropped=%v", len(delta.Nodes), dropped)
				}
				props := delta.Nodes[0].Props
				if props[bodyField] != "<div>interactive</div>" {
					t.Fatalf("missing %s: %#v", bodyField, props)
				}
				if props["allow_external_images"] != true || props["allow_actions"] != true {
					t.Fatalf("boolean flags lost: %#v", props)
				}
				if props["height"] != float64(420) {
					t.Fatalf("height lost: %#v", props["height"])
				}
				initState, ok := props["initial_state"].(map[string]any)
				if !ok || initState["step"] != float64(1) {
					t.Fatalf("initial_state lost: %#v", props["initial_state"])
				}
				curState, ok := props["state"].(map[string]any)
				if !ok || curState["step"] != float64(2) || curState["ready"] != true {
					t.Fatalf("state lost: %#v", props["state"])
				}
			})
		}
	}
}
