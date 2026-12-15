package scoring

import (
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"strings"
)

func CanonicalSkill(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.NewReplacer(".", "", " ", "", "-", "").Replace(s)
	switch s {
	case "js":
		return "javascript"
	case "ts":
		return "typescript"
	case "k8s":
		return "kubernetes"
	case "postgres":
		return "postgresql"
	case "node", "nodejs":
		return "nodejs"
	case "golang":
		return "go"
	case "c#", "csharp":
		return "csharp"
	default:
		return s
	}
}

func CalculateSkills(candidateSkills []string, req models.JobRequirements) (float64, []string, []string, bool) {
	have := map[string]bool{}
	for _, s := range candidateSkills {
		have[CanonicalSkill(s)] = true
	}
	matched, missing := []string{}, []string{}
	totalWeight, matchedWeight := 0.0, 0.0
	knockedOut := false
	for _, s := range req.RequiredSkills {
		key := CanonicalSkill(s.Name)
		totalWeight += float64(s.Weight)
		if have[key] {
			matched = append(matched, s.Name)
			matchedWeight += float64(s.Weight)
		} else {
			missing = append(missing, s.Name)
			if s.MustHave {
				knockedOut = true
			}
		}
	}
	requiredFraction := 1.0
	if totalWeight > 0 {
		requiredFraction = matchedWeight / totalWeight
	}
	niceMatched := 0
	for _, s := range req.NiceToHaveSkills {
		found := have[CanonicalSkill(s)]
		if found {
			niceMatched++
			matched = append(matched, s)
		} else {
			missing = append(missing, s)
		}
	}
	score := requiredFraction
	if len(req.NiceToHaveSkills) > 0 {
		score = .85*requiredFraction + .15*float64(niceMatched)/float64(len(req.NiceToHaveSkills))
	}
	return score, matched, missing, knockedOut
}
