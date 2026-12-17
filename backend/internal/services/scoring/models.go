package scoring

// Education levels are ordered according to API Reference v1.
type education string

const (
    EducationNone       education = "NONE"
    EducationHighSchool education = "HIGH_SCHOOL"
    EducationBachelor   education = "BACHELOR"
    EducationMaster     education = "MASTER"
    EducationPhD        education = "PHD"
)

type skillrequirement struct {
    Name     string `json:"name"`
    Weight   float64 `json:"weight"`
    MustHave bool   `json:"must_have"`
}

type scoringweights struct {
    Skills         float64 `json:"skills"`
    Experience     float64 `json:"experience"`
    Education      float64 `json:"education"`
    TextSimilarity float64 `json:"text_similarity"`
}

func DefaultWeights() scoringweights {
    return scoringweights{Skills: 0.50, Experience: 0.20, Education: 0.10, TextSimilarity: 0.20}
}

type jobrequirements struct {
    Description       string            `json:"description"`
    RequiredSkills    []skillrequirement `json:"required_skills"`
    NiceToHaveSkills  []string           `json:"nice_to_have_skills"`
    MinYearsExperience int               `json:"min_years_experience"`
    MinEducation      education          `json:"min_education"`
    Weights           scoringweights     `json:"weights"`
    Version           int                `json:"version"`
}

type candidate struct {
    Skills          []string  `json:"skills"`
    YearsExperience int       `json:"years_experience"`
    Education       education `json:"education"`
    CVText          string    `json:"cv_text"`
}

type scorebreakdown struct {
    Skills         float64 `json:"skills"`
    Experience     float64 `json:"experience"`
    Education      float64 `json:"education"`
    TextSimilarity float64 `json:"text_similarity"`
}

type scoreresult struct {
    Score         float64       `json:"score"`
    Breakdown     scorebreakdown `json:"breakdown"`
    MatchedSkills []string      `json:"matched_skills"`
    MissingSkills []string      `json:"missing_skills"`
    KnockedOut    bool          `json:"knocked_out"`
    JobVersion    int           `json:"job_version"`
}

type scoringinput struct {
    Job       jobrequirements
    Candidate candidate
}

// SimilarityCalculator allows replacing the baseline similarity algorithm.
type similaritycalculator interface {
    Calculate(jobText, candidateText string) float64
}
