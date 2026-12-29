package contracts

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestMessageTimestampNormalizationAndNullOptionalIDs(t *testing.T) {
	raw := `{
		"version":"1.0",
		"message_id":"550e8400-e29b-41d4-a716-446655440000",
		"type":"REGISTER",
		"sender":"agent-analyst",
		"receiver":"coordinator",
		"timestamp":"2026-12-14T08:00:00+08:00",
		"payload":{"name":"仓库分析"}
	}`
	var msg Message
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	wantTime := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	if !msg.Timestamp.Time.Equal(wantTime) || msg.Timestamp.Location() != time.UTC {
		t.Fatalf("got timestamp %v (%v), want %v UTC", msg.Timestamp.Time, msg.Timestamp.Location(), wantTime)
	}
	if msg.RunID != nil || msg.TaskID != nil || msg.SubtaskID != nil {
		t.Fatalf("expected optional IDs to be nil")
	}

	encoded, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(encoded, &m); err != nil {
		t.Fatalf("unmarshal encoded failed: %v", err)
	}
	if m["timestamp"] != "2026-12-14T00:00:00Z" {
		t.Fatalf("got serialized timestamp %v, want 2026-12-14T00:00:00Z", m["timestamp"])
	}
	for _, key := range []string{"run_id", "task_id", "subtask_id"} {
		val, exists := m[key]
		if !exists || val != nil {
			t.Fatalf("expected %q to exist and be null, got exists=%v val=%v", key, exists, val)
		}
	}
}

func TestMessageRejectsInvalidUUIDNaiveTimestampAndNonObjectPayload(t *testing.T) {
	base := map[string]any{
		"version":    "1.0",
		"message_id": "550e8400-e29b-41d4-a716-446655440000",
		"type":       "REGISTER",
		"sender":     "agent-b",
		"receiver":   "coordinator",
		"timestamp":  "2026-12-14T00:00:00Z",
		"payload":    map[string]any{},
	}

	cases := []struct {
		name  string
		field string
		value any
	}{
		{"invalid_uuid", "message_id", "not-a-uuid"},
		{"naive_timestamp", "timestamp", "2026-12-14T00:00:00"},
		{"array_payload", "payload", []string{"not an object"}},
		{"null_payload", "payload", nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			copyMap := make(map[string]any, len(base))
			for k, v := range base {
				copyMap[k] = v
			}
			copyMap[tc.field] = tc.value
			data, _ := json.Marshal(copyMap)
			var msg Message
			if err := json.Unmarshal(data, &msg); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestTaskResultCrossReferenceAndEmptySliceSerialization(t *testing.T) {
	// Empty slices must serialize as [] not null.
	res := TaskResult{
		TaskID:    "t1",
		SubtaskID: "install",
		AgentID:   "agent-b",
		Status:    ResultSucceeded,
	}
	data, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if !strings.Contains(string(data), `"findings":[]`) || !strings.Contains(string(data), `"sources":[]`) {
		t.Fatalf("expected empty slices as [], got %s", string(data))
	}

	// Unknown source reference must fail.
	bad := TaskResult{
		TaskID:    "t1",
		SubtaskID: "install",
		AgentID:   "agent-b",
		Status:    ResultSucceeded,
		Findings:  []Finding{{ID: "f1", Text: "结论", SourceIDs: []string{"e99"}}},
		Sources:   []Evidence{{ID: "e1", Source: "https://example.test", Claim: "claim"}},
	}
	if err := bad.Validate(); err == nil || !strings.Contains(err.Error(), "unknown sources") {
		t.Fatalf("expected unknown sources error, got %v", err)
	}

	// Duplicate finding IDs must fail.
	dupFinding := TaskResult{
		TaskID:    "t1",
		SubtaskID: "install",
		AgentID:   "agent-b",
		Status:    ResultSucceeded,
		Findings: []Finding{
			{ID: "f1", Text: "a"},
			{ID: "f1", Text: "b"},
		},
	}
	if err := dupFinding.Validate(); err == nil || !strings.Contains(err.Error(), "unique") {
		t.Fatalf("expected duplicate finding id error, got %v", err)
	}
}

func TestTaskAssignmentAndBidValidation(t *testing.T) {
	sha := strings.Repeat("a", 40)
	assign := TaskAssignment{
		TaskID:         "task-1",
		SubtaskID:      "install",
		TaskType:       TaskInstallDependencies,
		RepositoryURL:  "https://github.com/acme/demo",
		CommitSHA:      sha,
		TimeoutSeconds: 60,
	}
	if err := assign.Validate(); err != nil {
		t.Fatalf("expected valid assignment, got %v", err)
	}

	badSHA := assign
	badSHA.CommitSHA = "main"
	if err := badSHA.Validate(); err == nil {
		t.Fatalf("expected invalid commit_sha error")
	}

	badBid := Bid{SubtaskID: "install", CapabilityScore: 101, Quote: 20}
	if err := badBid.Validate(); err == nil {
		t.Fatalf("expected out-of-range capability_score error")
	}
}
