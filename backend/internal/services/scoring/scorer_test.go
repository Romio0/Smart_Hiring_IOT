package scoring

import (
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"testing"
)

func TestContractWorkedExample(t *testing.T) {
	job := &models.Job{JobID: 2001, Version: 1, Description: "Build event pipelines", Requirements: models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "python", Weight: 5, MustHave: true}, {Name: "kafka", Weight: 3}, {Name: "redis", Weight: 2}}, NiceToHaveSkills: []string{"docker", "kubernetes"}, MinYearsExperience: 3, MinEducation: models.EducationBachelor}, Weights: models.ScoringWeights{Skills: .5, Experience: .2, Education: .1, TextSimilarity: .2}}
	app := &models.Application{JobID: 2001, Skills: []string{"python", "redis", "docker"}, YearsExperience: 5, Education: models.EducationMaster, CVText: "Build event pipelines with Python and Redis. Docker experience."}
	if err := ScoreApplication(job, app); err != nil {
		t.Fatal(err)
	}
	if *app.Score < 70 || *app.Score > 100 {
		t.Fatalf("unexpected score %v", *app.Score)
	}
	if app.Breakdown.Skills != .67 {
		t.Fatalf("skills score = %v, want .67", app.Breakdown.Skills)
	}
	if app.KnockedOut {
		t.Fatal("candidate should not be knocked out")
	}
}
func TestMustHaveKnockout(t *testing.T) {
	req := models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "python", Weight: 1, MustHave: true}}}
	_, _, _, ko := CalculateSkills([]string{"go"}, req)
	if !ko {
		t.Fatal("expected knockout")
	}
}
