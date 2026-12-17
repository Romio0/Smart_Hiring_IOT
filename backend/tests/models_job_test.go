package tests

import (
	"encoding/json"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"testing"
)

func TestJobRequirementsJSONUsesDatabaseKeys(t *testing.T) {
	requirements := models.JobRequirements{
		MinYearsExperience: 3,
		MinEducation:       models.EducationBachelor,
	}

	data, err := json.Marshal(requirements)
	if err != nil {
		t.Fatalf("Failed to marshal JobRequirements: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatalf("Failed to unmarshal JSON: %v", err)
	}

	if _, exists := result["min_years"]; !exists {
		t.Error("Expected min_years key in JSON")
	}

	if _, exists := result["min_years_experience"]; exists {
		t.Error("Unexpected min_years_experience key in database JSON")
	}
}
