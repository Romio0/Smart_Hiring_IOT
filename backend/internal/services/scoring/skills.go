package scoring

import (
	"regexp"
	"sort"
	"strings"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func normalizeSkillSet(skills []string) map[string]struct{} {
	set := make(map[string]struct{}, len(skills))

	for _, skill := range skills {
		if normalized := NormalizeSkill(skill); normalized != "" {
			set[normalized] = struct{}{}
		}
	}

	return set
}

func matchSkills(job models.JobRequirements, candidateSkills []string) (float64, []string, []string, bool) {
	candidate := normalizeSkillSet(candidateSkills)

	requiredTotal := 0.0
	requiredMatched := 0.0

	matchedSet := make(map[string]struct{})
	missingSet := make(map[string]struct{})
	knockedOut := false

	for _, req := range job.RequiredSkills {
		name := NormalizeSkill(req.Name)
		if name == "" {
			continue
		}

		weight := req.Weight
		if weight <= 0 {
			weight = 1
		}

		requiredTotal += float64(weight)

		if _, ok := candidate[name]; ok {
			requiredMatched += float64(weight)
			matchedSet[name] = struct{}{}
		} else {
			missingSet[name] = struct{}{}

			if req.MustHave {
				knockedOut = true
			}
		}
	}

	requiredFraction := 0.0
	if requiredTotal > 0 {
		requiredFraction = requiredMatched / requiredTotal
	}

	niceTotal := 0.0
	niceMatched := 0.0

	for _, skill := range job.NiceToHaveSkills {
		name := NormalizeSkill(skill)
		if name == "" {
			continue
		}

		niceTotal++

		if _, ok := candidate[name]; ok {
			niceMatched++
			matchedSet[name] = struct{}{}
		} else {
			missingSet[name] = struct{}{}
		}
	}

	skillsScore := requiredFraction

	if niceTotal > 0 {
		niceFraction := niceMatched / niceTotal
		skillsScore = 0.85*requiredFraction + 0.15*niceFraction
	}

	matched := make([]string, 0, len(matchedSet))
	for skill := range matchedSet {
		matched = append(matched, skill)
	}
	sort.Strings(matched)

	missing := make([]string, 0, len(missingSet))
	for skill := range missingSet {
		missing = append(missing, skill)
	}
	sort.Strings(missing)

	return clamp01(skillsScore), matched, missing, knockedOut
}

// skillAliasesFor returns every known spelling that maps to the same
// canonical skill, including the canonical spelling itself.
func skillAliasesFor(skill string) []string {
	canonical := NormalizeSkill(skill)
	if canonical == "" {
		return nil
	}

	aliases := map[string]struct{}{
		canonical: {},
	}

	for alias, target := range skillAliases {
		if target == canonical {
			aliases[alias] = struct{}{}
		}
	}

	result := make([]string, 0, len(aliases))
	for alias := range aliases {
		result = append(result, alias)
	}
	sort.Strings(result)

	return result
}

// containsWholeSkill checks whether a skill appears as a whole token.
// Characters commonly used inside skill names (+, #, and .) are treated
// as part of the skill name, not as word boundaries.
func containsWholeSkill(text, skill string) bool {
	skill = strings.TrimSpace(skill)
	if skill == "" {
		return false
	}

	pattern := `(?i)(^|[^a-z0-9+#.])` +
		regexp.QuoteMeta(skill) +
		`([^a-z0-9+#.]|$)`

	matched, err := regexp.MatchString(pattern, text)
	return err == nil && matched
}

// ExtractSkills extracts only skills declared in the job requirements.
// Matching is case-insensitive, whole-word based, and alias-aware.
func ExtractSkills(cvText string, job models.JobRequirements) []string {
	text := strings.ToLower(cvText)
	found := make(map[string]struct{})

	addIfPresent := func(raw string) {
		canonical := NormalizeSkill(raw)
		if canonical == "" {
			return
		}

		for _, alias := range skillAliasesFor(canonical) {
			if containsWholeSkill(text, alias) {
				found[canonical] = struct{}{}
				return
			}
		}
	}

	for _, req := range job.RequiredSkills {
		addIfPresent(req.Name)
	}

	for _, skill := range job.NiceToHaveSkills {
		addIfPresent(skill)
	}

	result := make([]string, 0, len(found))
	for skill := range found {
		result = append(result, skill)
	}

	sort.Strings(result)
	return result
}
