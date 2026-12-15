package repositories

import (
	"strings"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func normalizeSkill(skill string) string {
	s := strings.ToLower(strings.TrimSpace(skill))
	switch s {
	case "js":
		return "javascript"
	case "ts":
		return "typescript"
	case "k8s":
		return "kubernetes"
	case "postgres":
		return "postgresql"
	case "node", "node.js", "nodejs":
		return "nodejs"
	case "golang":
		return "go"
	case "c#", "csharp":
		return "csharp"
	default:
		return s
	}
}

func normalizeSkills(skills []string) []string {
	if len(skills) == 0 {
		return []string{}
	}
	result := make([]string, 0, len(skills))
	seen := make(map[string]struct{}, len(skills))
	for _, skill := range skills {
		canonical := normalizeSkill(skill)
		if canonical == "" {
			continue
		}
		if _, exists := seen[canonical]; exists {
			continue
		}
		seen[canonical] = struct{}{}
		result = append(result, canonical)
	}
	return result
}

func normalizeJobRequirements(requirements models.JobRequirements) models.JobRequirements {
	normalized := requirements
	normalized.RequiredSkills = append([]models.SkillRequirement(nil), requirements.RequiredSkills...)
	for i := range normalized.RequiredSkills {
		normalized.RequiredSkills[i].Name = normalizeSkill(normalized.RequiredSkills[i].Name)
	}
	normalized.NiceToHaveSkills = normalizeSkills(requirements.NiceToHaveSkills)
	return normalized
}
