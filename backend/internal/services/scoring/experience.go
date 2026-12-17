package scoring

import (
	"regexp"
	"strconv"
	"strings"
)

var experiencePatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(?:^|[^0-9.])(\d{1,2}(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)\s+(?:of\s+)?(?:experience|exp)\b`),
	regexp.MustCompile(`(?i)(?:experience|exp)\s*[:\-]?\s*(\d{1,2}(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)\b`),
	regexp.MustCompile(`(?i)(?:^|[^0-9.])(\d{1,2}(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)\b`),
}

// ExtractYearsExperience extracts the first plausible experience duration.
// Explicit experience patterns have priority over the generic years pattern.
func ExtractYearsExperience(cvText string) float64 {
	text := strings.ToLower(cvText)

	for _, pattern := range experiencePatterns {
		matches := pattern.FindAllStringSubmatch(text, -1)

		for _, match := range matches {
			if len(match) < 2 {
				continue
			}

			value, err := strconv.ParseFloat(match[1], 64)
			if err != nil {
				continue
			}

			if value >= 0 && value <= 60 {
				return value
			}
		}
	}

	return 0
}

func experienceScore(years, minimum float64) float64 {
	if minimum <= 0 {
		return 1
	}

	if years <= 0 {
		return 0
	}

	return clamp01(years / minimum)
}
