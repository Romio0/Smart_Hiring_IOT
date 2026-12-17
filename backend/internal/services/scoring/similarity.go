package scoring

// TextSimilarityProvider calculates similarity between job and candidate text.
// Implementations must return a score between 0 and 1.
type TextSimilarityProvider interface {
	Calculate(jobText, candidateText string) float64
}

// TFIDFSimilarity is the default TF-IDF cosine similarity implementation.
type TFIDFSimilarity struct{}

func (TFIDFSimilarity) Calculate(jobText, candidateText string) float64 {
	return TextSimilarity(jobText, candidateText)
}
