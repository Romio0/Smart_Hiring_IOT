package scoring

import (
	"math"
	"regexp"
	"strings"
)

var tokenRE = regexp.MustCompile(`[a-zA-Z0-9+#.]+`)

func TextSimilarity(a, b string) float64 {
	ta, tb := tokens(a), tokens(b)
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	vocab := map[string]bool{}
	for t := range ta {
		vocab[t] = true
	}
	for t := range tb {
		vocab[t] = true
	}
	dot, na, nb := 0.0, 0.0, 0.0
	for t := range vocab {
		x, y := ta[t], tb[t]
		dot += x * y
		na += x * x
		nb += y * y
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return math.Max(0, math.Min(1, dot/(math.Sqrt(na)*math.Sqrt(nb))))
}
func tokens(s string) map[string]float64 {
	out := map[string]float64{}
	for _, t := range tokenRE.FindAllString(strings.ToLower(s), -1) {
		if len(t) > 1 {
			out[t]++
		}
	}
	return out
}
