package scoring

import (
    "math"
    "regexp"
    "strings"
)


type TFIDFCosine struct{}

var tokenPattern = regexp.MustCompile(`[a-z0-9+#.]+`)

func tokenize(text string) []string {
    raw := tokenPattern.FindAllString(strings.ToLower(text), -1)
    tokens := make([]string, 0, len(raw))
    for _, token := range raw {
        token = strings.Trim(token, ".")
        if token != "" { tokens = append(tokens, token) }
    }
    return tokens
}

func (TFIDFCosine) Calculate(jobText, candidateText string) float64 {
    docs := [][]string{tokenize(jobText), tokenize(candidateText)}
    if len(docs[0]) == 0 || len(docs[1]) == 0 { return 0 }

    df := map[string]int{}
    for _, doc := range docs {
        seen := map[string]bool{}
        for _, term := range doc {
            if !seen[term] { df[term]++; seen[term] = true }
        }
    }

    vectors := make([]map[string]float64, 2)
    norms := make([]float64, 2)
    for i, doc := range docs {
        tf := map[string]int{}
        for _, term := range doc { tf[term]++ }
        vectors[i] = map[string]float64{}
        for term, count := range tf {
            idf := math.Log(1 + 2.0/float64(df[term]))
            weight := float64(count)/float64(len(doc)) * idf
            vectors[i][term] = weight
            norms[i] += weight*weight
        }
        norms[i] = math.Sqrt(norms[i])
    }
    if norms[0] == 0 || norms[1] == 0 { return 0 }
    var dot float64
    for term, weight := range vectors[0] { dot += weight*vectors[1][term] }
    score := dot/(norms[0]*norms[1])
    if score < 0 { return 0 }
    if score > 1 { return 1 }
    return score
}
