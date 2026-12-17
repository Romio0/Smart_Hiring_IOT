package scoring

import (
	"math"
	"regexp"
	"strings"
	"unicode"
)

var tokenPattern = regexp.MustCompile(`[\pL\pN+#.]+`)

func tokenize(text string) []string {
	raw := tokenPattern.FindAllString(strings.ToLower(text), -1)
	out := make([]string, 0, len(raw))
	for _, token := range raw {
		token = strings.Trim(token, ".")
		if token != "" {
			out = append(out, token)
		}
	}
	return out
}

// TextSimilarity returns TF-IDF cosine similarity for the two supplied texts.
// The IDF corpus consists of the job document and the candidate CV.
func TextSimilarity(jobText, cvText string) float64 {
	a, b := tokenize(jobText), tokenize(cvText)
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	df := map[string]int{}
	for _, doc := range [][]string{a, b} {
		seen := map[string]bool{}
		for _, t := range doc {
			seen[t] = true
		}
		for t := range seen {
			df[t]++
		}
	}
	vector := func(tokens []string) map[string]float64 {
		tf := map[string]float64{}
		for _, t := range tokens {
			tf[t]++
		}
		v := map[string]float64{}
		for t, count := range tf {
			idf := math.Log(3.0/float64(1+df[t])) + 1
			v[t] = (count / float64(len(tokens))) * idf
		}
		return v
	}
	va, vb := vector(a), vector(b)
	dot, na, nb := 0.0, 0.0, 0.0
	for t, x := range va {
		dot += x * vb[t]
		na += x * x
	}
	for _, y := range vb {
		nb += y * y
	}
	if na == 0 || nb == 0 {
		return 0
	}
	score := dot / (math.Sqrt(na) * math.Sqrt(nb))
	if score < 0 {
		return 0
	}
	if score > 1 {
		return 1
	}
	return score
}

func normalizeWhitespace(s string) string {
	var b strings.Builder
	space := false
	for _, r := range strings.TrimSpace(s) {
		if unicode.IsSpace(r) {
			if !space {
				b.WriteByte(' ')
			}
			space = true
		} else {
			b.WriteRune(r)
			space = false
		}
	}
	return b.String()
}
