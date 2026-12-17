package scoring

import (
	"archive/zip"
	"bytes"
	"math"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func ptr[T any](v T) *T { return &v }

func TestContractWorkedExample(t *testing.T) {
	job := &models.Job{
		Version:     1,
		Description: "Build high-throughput event pipelines",
		Requirements: models.JobRequirements{
			RequiredSkills: []models.SkillRequirement{
				{Name: "python", Weight: 5, MustHave: true},
				{Name: "kafka", Weight: 3},
				{Name: "redis", Weight: 2},
			},
			NiceToHaveSkills:   []string{"docker", "kubernetes"},
			MinYearsExperience: 3,
			MinEducation:       models.EducationBachelor,
		},
		Weights: models.ScoringWeights{
			Skills:         0.50,
			Experience:     0.20,
			Education:      0.10,
			TextSimilarity: 0.20,
		},
	}

	result, err := ScoreCandidateWithSimilarity(
		job,
		CandidateInput{
			Skills:          []string{"python", "redis", "docker"},
			YearsExperience: ptr(5.0),
			Education:       ptr(models.EducationMaster),
		},
		mockSimilarity{value: 0.4},
	)

	if err != nil {
		t.Fatal(err)
	}

	if math.Abs(result.Breakdown.Skills-0.67) > 1e-9 {
		t.Errorf("skills = %v, want 0.67", result.Breakdown.Skills)
	}

	if result.Breakdown.Experience != 1 {
		t.Errorf("experience = %v, want 1", result.Breakdown.Experience)
	}

	if result.Breakdown.Education != 1 {
		t.Errorf("education = %v, want 1", result.Breakdown.Education)
	}

	if result.Breakdown.TextSimilarity != 0.4 {
		t.Errorf("text similarity = %v, want 0.4",
			result.Breakdown.TextSimilarity)
	}

	if result.Score != 71.50 {
		t.Errorf("score = %.2f, want 71.50", result.Score)
	}
}

func TestMustHaveKnockoutStillScores(t *testing.T) {
	job := &models.Job{Requirements: models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "go", Weight: 1, MustHave: true}}}, Weights: models.ScoringWeights{Skills: 1}}
	result, err := ScoreCandidate(job, CandidateInput{Skills: []string{"python"}})
	if err != nil {
		t.Fatal(err)
	}
	if !result.KnockedOut || result.Score != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestAliases(t *testing.T) {
	cases := map[string]string{" JS ": "javascript", "ts": "typescript", "k8s": "kubernetes", "postgres": "postgresql", "node.js": "nodejs", "golang": "go", "c#": "csharp"}
	for input, want := range cases {
		if got := NormalizeSkill(input); got != want {
			t.Errorf("%q => %q, want %q", input, got, want)
		}
	}
}

func TestExtractionUsesStructuredValuesFirst(t *testing.T) {
	job := &models.Job{Requirements: models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "python", Weight: 1}}}}
	years := 2.0
	edu := models.EducationBachelor
	result, err := ScoreCandidate(job, CandidateInput{CVText: "10 years experience. Java developer.", Skills: []string{"python"}, YearsExperience: &years, Education: &edu})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Skills) != 1 || result.Skills[0] != "python" || result.YearsExperience != 2 || result.Education != models.EducationBachelor {
		t.Fatalf("structured values not used: %+v", result)
	}
}

func TestExtractors(t *testing.T) {
	if got := ExtractYearsExperience("Backend engineer with 5 years of experience"); got != 5 {
		t.Fatalf("years=%v", got)
	}
	if got := ExtractEducation("MSc Computer Science"); got != models.EducationMaster {
		t.Fatalf("education=%s", got)
	}
	req := models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "js", Weight: 1}}}
	got := ExtractSkills("Experienced JavaScript developer", req)
	if len(got) != 1 || got[0] != "javascript" {
		t.Fatalf("skills=%v", got)
	}
}

func TestDOCXExtraction(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("word/document.xml")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte(`<w:document xmlns:w="x"><w:body><w:p><w:r><w:t>Python Engineer</w:t></w:r></w:p></w:body></w:document>`))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ExtractCVText("candidate.docx", buf.Bytes())
	if err != nil || got != "Python Engineer" {
		t.Fatalf("got %q, err %v", got, err)
	}
}

func TestTextSimilarityBounds(t *testing.T) {
	got := TextSimilarity("python kafka redis", "python kafka developer")
	if got <= 0 || got > 1 {
		t.Fatalf("similarity out of range: %v", got)
	}
	if TextSimilarity("", "anything") != 0 {
		t.Fatal("empty input should score 0")
	}
}

func TestExplicitEmptySkillsDoNotFallBackToCV(t *testing.T) {
	job := &models.Job{Requirements: models.JobRequirements{
		RequiredSkills: []models.SkillRequirement{{Name: "python", Weight: 1}},
	}, Weights: models.ScoringWeights{Skills: 1}}
	result, err := ScoreCandidate(job, CandidateInput{
		CVText: "Python developer", Skills: []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Skills) != 0 || result.Score != 0 {
		t.Fatalf("explicit empty skills should take precedence: %+v", result)
	}

}

func TestExtractYearsExperienceEdgeCases(t *testing.T) {
	tests := []struct {
		name string
		cv   string
		want float64
	}{
		{"standard experience", "5 years of experience", 5},
		{"experience first", "Experience: 3 years", 3},
		{"plus years", "7+ years", 7},
		{"skip invalid value", "80 years, 4 years of experience", 4},
		{"reject graduation year", "Graduated in 2022 years", 0},
		{"no experience", "No experience mentioned", 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ExtractYearsExperience(tt.cv)
			if got != tt.want {
				t.Errorf("ExtractYearsExperience(%q) = %v, want %v", tt.cv, got, tt.want)
			}
		})
	}
}

func TestExperienceScoreContract(t *testing.T) {
	tests := []struct {
		name    string
		years   float64
		minimum float64
		want    float64
	}{
		{"zero minimum", 5, 0, 1},
		{"below minimum", 2, 4, 0.5},
		{"equal minimum", 4, 4, 1},
		{"above minimum", 8, 4, 1},
		{"zero experience", 0, 4, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := experienceScore(tt.years, tt.minimum)
			if got != tt.want {
				t.Errorf("experienceScore(%v, %v) = %v, want %v",
					tt.years, tt.minimum, got, tt.want)
			}
		})
	}
}

func TestNormalizeEducationAliases(t *testing.T) {
	tests := []struct {
		input string
		want  models.EducationLevel
	}{
		{"Ph.D.", models.EducationPhD},
		{"Doctorate", models.EducationPhD},
		{"M.Sc.", models.EducationMaster},
		{"MBA", models.EducationMaster},
		{"B.Sc.", models.EducationBachelor},
		{"B.A.", models.EducationBachelor},
		{"High School", models.EducationHighSchool},
		{"Unknown", models.EducationNone},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := NormalizeEducation(tt.input)
			if got != tt.want {
				t.Errorf("NormalizeEducation(%q) = %v, want %v",
					tt.input, got, tt.want)
			}
		})
	}
}

func TestExtractEducationPursuingDegree(t *testing.T) {
	got := ExtractEducation("Currently studying for a Master's degree")
	if got == models.EducationMaster {
		t.Error("ongoing master's degree should not be treated as completed")
	}
}

func TestEducationScoreContract(t *testing.T) {
	tests := []struct {
		name      string
		candidate models.EducationLevel
		minimum   models.EducationLevel
		want      float64
	}{
		{"no minimum", models.EducationNone, models.EducationNone, 1},
		{"below minimum", models.EducationBachelor, models.EducationMaster, 2.0 / 3.0},
		{"equal minimum", models.EducationMaster, models.EducationMaster, 1},
		{"above minimum", models.EducationPhD, models.EducationMaster, 1},
		{"no candidate education", models.EducationNone, models.EducationBachelor, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := educationScore(tt.candidate, tt.minimum)
			if math.Abs(got-tt.want) > 0.0001 {
				t.Errorf("educationScore() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTextSimilarityEdgeCases(t *testing.T) {
	tests := []struct {
		name string
		job  string
		cv   string
	}{
		{"empty job", "", "golang developer"},
		{"empty cv", "golang developer", ""},
		{"both empty", "", ""},
		{"whitespace only", "   ", "\n\t"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TextSimilarity(tt.job, tt.cv)
			if got != 0 {
				t.Errorf("TextSimilarity() = %v, want 0", got)
			}
		})
	}
}

func TestTextSimilarityBoundsAndUnicode(t *testing.T) {
	tests := []struct {
		name string
		job  string
		cv   string
	}{
		{"identical English", "Go developer Kubernetes", "Go developer Kubernetes"},
		{"identical Arabic", "مطور برمجيات وقواعد بيانات", "مطور برمجيات وقواعد بيانات"},
		{"mixed language", "Go مطور برمجيات", "Go مطور برمجيات"},
		{"different text", "Python developer", "Graphic designer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TextSimilarity(tt.job, tt.cv)
			if got < 0 || got > 1 {
				t.Errorf("TextSimilarity() = %v, expected value between 0 and 1", got)
			}
		})
	}
}

func TestExtractCVTextEmptyAndInvalidFiles(t *testing.T) {
	tests := []struct {
		name     string
		filename string
		data     []byte
	}{
		{"empty TXT", "cv.txt", []byte{}},
		{"whitespace TXT", "cv.txt", []byte("   \n\t  ")},
		{"invalid UTF8 TXT", "cv.txt", []byte{0xff, 0xfe}},
		{"unsupported extension", "cv.exe", []byte("content")},
		{"invalid DOCX", "cv.docx", []byte("not a zip file")},
		{"empty PDF", "cv.pdf", []byte{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ExtractCVText(tt.filename, tt.data)
			if err == nil {
				t.Error("expected an error, got nil")
			}
		})
	}
}

type mockSimilarity struct {
	value float64
}

func (m mockSimilarity) Calculate(jobText, candidateText string) float64 {
	return m.value
}

func TestScoreCandidateWithCustomSimilarity(t *testing.T) {
	job := &models.Job{}

	result, err := ScoreCandidateWithSimilarity(
		job,
		CandidateInput{},
		mockSimilarity{value: 0.75},
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Breakdown.TextSimilarity != 0.75 {
		t.Fatalf("expected similarity 0.75, got %v",
			result.Breakdown.TextSimilarity)
	}
}

func TestScoreCandidateRejectsInvalidSimilarity(t *testing.T) {
	job := &models.Job{}

	_, err := ScoreCandidateWithSimilarity(
		job,
		CandidateInput{},
		mockSimilarity{value: math.NaN()},
	)

	if err == nil {
		t.Fatal("expected error for NaN similarity")
	}
}

func TestScoreCandidateRejectsInfiniteSimilarity(t *testing.T) {
	job := &models.Job{}

	tests := []float64{
		math.Inf(1),
		math.Inf(-1),
	}

	for _, value := range tests {
		_, err := ScoreCandidateWithSimilarity(
			job,
			CandidateInput{},
			mockSimilarity{value: value},
		)

		if err == nil {
			t.Errorf("expected error for similarity %v", value)
		}
	}
}

func TestScoreCandidateClampsSimilarity(t *testing.T) {
	job := &models.Job{
		Weights: models.ScoringWeights{
			TextSimilarity: 1,
		},
	}

	tests := []struct {
		value float64
		want  float64
	}{
		{value: 1.5, want: 1},
		{value: -0.5, want: 0},
	}

	for _, tt := range tests {
		result, err := ScoreCandidateWithSimilarity(
			job,
			CandidateInput{},
			mockSimilarity{value: tt.value},
		)

		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if result.Breakdown.TextSimilarity != tt.want {
			t.Errorf("got %v, want %v",
				result.Breakdown.TextSimilarity, tt.want)
		}
	}
}
