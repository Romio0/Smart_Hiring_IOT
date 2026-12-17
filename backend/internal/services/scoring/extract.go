package scoring

import (
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"regexp"
	"strconv"
	"strings"
)

var yearsRE = regexp.MustCompile(`(?i)(\d+(?:\.\d+)?)\s*\+?\s*years?`)

func ExtractSkills(cv string, req models.JobRequirements) []string {
	text := strings.ToLower(cv)
	found := []string{}
	seen := map[string]bool{}
	check := func(name string) {
		key := CanonicalSkill(name)
		if key == "" || seen[key] {
			return
		}
		pattern := `(?i)(^|[^a-z0-9+#])` + regexp.QuoteMeta(name) + `([^a-z0-9+#]|$)`
		if regexp.MustCompile(pattern).MatchString(text) {
			seen[key] = true
			found = append(found, name)
		}
	}
	for _, s := range req.RequiredSkills {
		check(s.Name)
	}
	for _, s := range req.NiceToHaveSkills {
		check(s)
	}
	return found
}
func ExtractYearsExperience(cv string) float64 {
	m := yearsRE.FindStringSubmatch(cv)
	if len(m) < 2 {
		return 0
	}
	n, _ := strconv.ParseFloat(m[1], 64)
	if n < 0 || n > 60 {
		return 0
	}
	return n
}
func ExtractEducation(cv string) models.EducationLevel {
	s := strings.ToLower(cv)
	switch {
	case strings.Contains(s, "phd"), strings.Contains(s, "ph.d"), strings.Contains(s, "doctorate"):
		return models.EducationPhD
	case strings.Contains(s, "master"), strings.Contains(s, "msc"), strings.Contains(s, "mba"):
		return models.EducationMaster
	case strings.Contains(s, "bachelor"), strings.Contains(s, "b.sc"), strings.Contains(s, "bsc"):
		return models.EducationBachelor
	case strings.Contains(s, "high school"):
		return models.EducationHighSchool
	default:
		return models.EducationNone
	}
}
