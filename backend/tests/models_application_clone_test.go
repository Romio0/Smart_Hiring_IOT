package tests

import (
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"testing"
)

func TestApplicationCloneDoesNotShareMutableFields(t *testing.T) {
	phone := "123"
	location := "Cairo"
	score := 80.0
	version := int32(2)
	note := "note"
	app := &models.Application{
		Phone: &phone, Location: &location, Score: &score, ScoredVersion: &version,
		DecisionNote: &note, Skills: []string{"Go"}, MatchedSkills: []string{"SQL"},
		MissingSkills: []string{"Docker"}, Breakdown: &models.ScoreBreakdown{Skills: 90},
	}
	clone := app.Clone()
	clone.Skills[0] = "Python"
	clone.MatchedSkills[0] = "Redis"
	clone.MissingSkills[0] = "Kafka"
	*clone.Phone = "456"
	*clone.Location = "Giza"
	*clone.Score = 10
	*clone.ScoredVersion = 3
	*clone.DecisionNote = "changed"
	clone.Breakdown.Skills = 1
	if app.Skills[0] != "Go" || app.MatchedSkills[0] != "SQL" || app.MissingSkills[0] != "Docker" {
		t.Fatal("clone shares slice storage with original")
	}
	if *app.Phone != "123" || *app.Location != "Cairo" || *app.Score != 80 || *app.ScoredVersion != 2 || *app.DecisionNote != "note" || app.Breakdown.Skills != 90 {
		t.Fatal("clone shares pointer storage with original")
	}
}
