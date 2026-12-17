package cv
import(
	"regexp"
	"strconv"
	"strings"
)
type candidateAttributes struct{
	Skills []string `json:"skills"`
	experienceyear int `json:"exp_years"`
	education string `json:"education"`
}
var skillAliases = map[string][]string{
	"javascript": {"js", "javascript"},
	"typescript": {"ts", "typescript"},
	"kubernetes":  {"k8s", "kubernetes"},
	"postgresql":  {"postgres", "postgresql"},
	"nodejs":      {"node", "node.js", "nodejs"},
	"go":          {"golang", "go"},
	"csharp":      {"c#", "csharp"},
}
func parsecv(text string, jobskills []string) candidateAttributes{
	normalizedtext:=strings.ToLower(text)
	result := candidateAttributes{
		Skills: extractskills(normalizedtext,jobskills),
		experienceyear: extractexp(normalizedtext),
		education: extracteducation(normalizedtext),
	}
	return result
}
func extractskills(text string, jobSkills []string) []string {

	found := make([]string, 0)
	seen := make(map[string]bool)

	for _, skill := range jobSkills {

		skill = strings.ToLower(strings.TrimSpace(skill))

		if skill == "" {
			continue
		}

		canonical := canonicalskills(skill)

		// Check canonical name and all its aliases.
		variants := []string{canonical}
		variants = append(variants, skillAliases[canonical]...)

		matched := false

		for _, variant := range variants {

			pattern := `(^|[^a-z0-9])` +
				regexp.QuoteMeta(variant) +
				`($|[^a-z0-9])`

			re := regexp.MustCompile(pattern)

			if re.MatchString(text) {
				matched = true
				break
			}
		}

		if matched && !seen[canonical] {
			found = append(found, canonical)
			seen[canonical] = true
		}
	}

	return found
}
func canonicalskills(skill string) string{
	for canonical, aliases :=range skillAliases{
		if skill == canonical{
			return canonical
		}
		for _,alias :=range aliases{
			if skill == alias{
				return canonical
			}
		}
	}
	return skill
}
func extractexp(text string) int {

	patterns := []string{
		`(\d{1,2})\s*\+?\s*(?:years?|yrs?)(?:\s+of)?\s+(?:experience|exp)`,
		`(?:experience|exp)\s*(?:of)?\s*(\d{1,2})\s*(?:years?|yrs?)`,
	}

	for _, pattern := range patterns {

		re := regexp.MustCompile(pattern)
		match := re.FindStringSubmatch(text)

		if len(match) > 1 {

			years, err := strconv.Atoi(match[1])

			if err == nil && years >= 0 && years <= 60 {
				return years
			}
		}
	}

	return 0
}

// extractEducation detects the highest recognized education level.
func extracteducation(text string) string {

	educationLevels := []struct {
		level    string
		keywords []string
	}{
		{
			level: "PHD",
			keywords: []string{
				"phd",
				"ph.d",
				"doctorate",
				"doctoral degree",
			},
		},
		{
			level: "MASTER",
			keywords: []string{
				"master",
				"msc",
				"m.sc",
				"mba",
				"ma degree",
			},
		},
		{
			level: "BACHELOR",
			keywords: []string{
				"bachelor",
				"bsc",
				"b.sc",
				"ba degree",
				"undergraduate degree",
			},
		},
		{
			level: "HIGH_SCHOOL",
			keywords: []string{
				"high school",
				"secondary school",
				"high school diploma",
			},
		},
	}

	for _, education := range educationLevels {

		for _, keyword := range education.keywords {

			pattern := `(^|[^a-z0-9])` +
				regexp.QuoteMeta(keyword) +
				`($|[^a-z0-9])`

			re := regexp.MustCompile(pattern)

			if re.MatchString(text) {
				return education.level
			}
		}
	}

	return "NONE"
}