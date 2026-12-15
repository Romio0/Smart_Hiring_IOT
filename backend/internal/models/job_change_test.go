package models

import (
	"encoding/json"
	"testing"
)

func TestJobChangeTypeValues(t *testing.T) {
	types := []JobChangeType{
		ChangeTopChanged,
		ChangeDecisionChanged,
		ChangeJobUpdated,
		ChangeRescoreCompleted,
		ChangeJobClosed,
	}

	expected := []string{
		"TOP_CHANGED",
		"DECISION_CHANGED",
		"JOB_UPDATED",
		"RESCORE_COMPLETED",
		"JOB_CLOSED",
	}

	for i, eventType := range types {
		if string(eventType) != expected[i] {
			t.Errorf("expected %s, got %s", expected[i], eventType)
		}
	}
}

func TestJobChangeJSON(t *testing.T) {
	change := JobChange{
		JobID: 1001,
		Seq:   1,
		Type:  ChangeJobUpdated,
		Payload: map[string]any{
			"title":   "Backend Developer",
			"version": float64(2),
		},
	}

	data, err := json.Marshal(change)
	if err != nil {
		t.Fatalf("failed to marshal JobChange: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatalf("failed to unmarshal JobChange: %v", err)
	}

	expectedKeys := []string{
		"job_id", "seq", "type", "payload", "ts",
	}

	for _, key := range expectedKeys {
		if _, exists := result[key]; !exists {
			t.Errorf("missing JSON key: %s", key)
		}
	}

	if len(result) != len(expectedKeys) {
		t.Errorf("expected %d JSON keys, got %d", len(expectedKeys), len(result))
	}
}
