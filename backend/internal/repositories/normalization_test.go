package repositories

import (
	"reflect"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func TestNormalizeSkillAliases(t *testing.T) {
	tests := map[string]string{
		" JS ":     "javascript",
		"TS":       "typescript",
		"k8s":      "kubernetes",
		"Postgres": "postgresql",
		"Node.js":  "nodejs",
		"node":     "nodejs",
		"GOLANG":   "go",
		"C#":       "csharp",
	}
	for input, want := range tests {
		if got := normalizeSkill(input); got != want {
			t.Errorf("normalizeSkill(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestNormalizeSkillsDeduplicatesAliases(t *testing.T) {
	got := normalizeSkills([]string{" JS ", "javascript", "Golang", "go", " ", "k8s"})
	want := []string{"javascript", "go", "kubernetes"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeSkills() = %#v, want %#v", got, want)
	}
}

func TestNormalizeJobRequirements(t *testing.T) {
	got := normalizeJobRequirements(models.JobRequirements{
		RequiredSkills:   []models.SkillRequirement{{Name: " JS ", Weight: 2}},
		NiceToHaveSkills: []string{"Postgres", "postgresql"},
	})
	if got.RequiredSkills[0].Name != "javascript" {
		t.Fatalf("required skill not normalized: %#v", got.RequiredSkills)
	}
	want := []string{"postgresql"}
	if !reflect.DeepEqual(got.NiceToHaveSkills, want) {
		t.Fatalf("nice-to-have skills = %#v, want %#v", got.NiceToHaveSkills, want)
	}
}
