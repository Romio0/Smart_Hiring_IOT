package tests

import (
	"encoding/json"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"testing"
)

func TestApplicationStatusValues(t *testing.T) {
	statuses := []models.ProcessingStatus{models.ProcessingStatusQueued, models.ProcessingStatusScored, models.ProcessingStatusFailed}
	expectedStatuses := []string{"QUEUED", "SCORED", "FAILED"}

	for i, status := range statuses {
		if string(status) != expectedStatuses[i] {
			t.Errorf("Expected %s, got %s", expectedStatuses[i], status)
		}
	}

	decisions := []models.ApplicationDecision{models.DecisionNew, models.DecisionShortlisted, models.DecisionRejected, models.DecisionHired}
	expectedDecisions := []string{"NEW", "SHORTLISTED", "REJECTED", "HIRED"}

	for i, decision := range decisions {
		if string(decision) != expectedDecisions[i] {
			t.Errorf("Expected %s, got %s", expectedDecisions[i], decision)
		}
	}
}

func TestScoreBreakdownJSON(t *testing.T) {
	breakdown := models.ScoreBreakdown{
		Skills:         0.67,
		Experience:     1.0,
		Education:      1.0,
		TextSimilarity: 0.4,
	}

	data, err := json.Marshal(breakdown)
	if err != nil {
		t.Fatalf("Failed to marshal ScoreBreakdown: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatalf("Failed to unmarshal JSON: %v", err)
	}

	expectedKeys := []string{
		"skills", "experience", "education", "text_similarity",
	}

	for _, key := range expectedKeys {
		if _, exists := result[key]; !exists {
			t.Errorf("Expected JSON key %q", key)
		}
	}

	if len(result) != len(expectedKeys) {
		t.Errorf("Expected %d keys, got %d", len(expectedKeys), len(result))
	}
}

func TestApplicationNullableFields(t *testing.T) {
	app := models.Application{
		ApplicationID: "test-001",
		JobID:         1001,
		Name:          "Test Candidate",
		Email:         "test@example.com",
		CVText:        "Test CV",
		CVSHA256:      "abc123",
	}

	data, err := json.Marshal(app)
	if err != nil {
		t.Fatalf("Failed to marshal Application: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatalf("Failed to unmarshal JSON: %v", err)
	}

	nullableFields := []string{
		"phone",
		"location",
		"score",
		"breakdown",
		"matched_skills",
		"missing_skills",
		"decision_note",
		"scored_version",
		"scored_at",
	}

	for _, field := range nullableFields {
		if value, exists := result[field]; !exists || value != nil {
			t.Errorf("Expected %q to be present and null", field)
		}
	}
}

func TestApplicationSkillsDistinguishNullFromEmptyArray(t *testing.T) {
	tests := []struct {
		name     string
		value    []string
		expected string
	}{
		{
			name:     "nil represents SQL NULL",
			value:    nil,
			expected: "null",
		},
		{
			name:     "empty slice represents empty array",
			value:    []string{},
			expected: "[]",
		},
		{
			name:     "populated slice represents values",
			value:    []string{"python"},
			expected: `["python"]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := json.Marshal(tt.value)
			if err != nil {
				t.Fatalf("marshal failed: %v", err)
			}

			if string(data) != tt.expected {
				t.Errorf("expected %s, got %s", tt.expected, data)
			}
		})
	}
}
