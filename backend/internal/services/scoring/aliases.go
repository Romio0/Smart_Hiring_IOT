package scoring

import "strings"

var skillAliases = map[string]string{
	"js": "javascript", "ts": "typescript", "k8s": "kubernetes",
	"postgres": "postgresql", "node": "nodejs", "node.js": "nodejs",
	"nodejs": "nodejs", "golang": "go", "c#": "csharp", "csharp": "csharp",
}

// NormalizeSkill lowercases, trims and canonicalizes a skill name.
func NormalizeSkill(skill string) string {
	s := strings.ToLower(strings.TrimSpace(skill))
	if canonical, ok := skillAliases[s]; ok {
		return canonical
	}
	return s
}
