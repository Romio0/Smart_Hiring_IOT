package scoring

import "strings"

var skillAliases = map[string]string{
    "js": "javascript",
    "ts": "typescript",
    "k8s": "kubernetes",
    "postgres": "postgresql",
    "node": "nodejs",
    "node.js": "nodejs",
    "nodejs": "nodejs",
    "golang": "go",
    "c#": "csharp",
    "csharp": "csharp",
}

// NormalizeSkill applies lower-case, trimming, and the v1 alias table.
func NormalizeSkill(skill string) string {
    s := strings.ToLower(strings.TrimSpace(skill))
    if canonical, ok := skillAliases[s]; ok {
        return canonical
    }
    return s
}

func normalizeSkills(skills []string) map[string]struct{} {
    result := make(map[string]struct{}, len(skills))
    for _, skill := range skills {
        if normalized := NormalizeSkill(skill); normalized != "" {
            result[normalized] = struct{}{}
        }
    }
    return result
}
