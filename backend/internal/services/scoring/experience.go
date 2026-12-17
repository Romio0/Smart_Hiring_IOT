package scoring

func CalculateExperience(years, minimum float64) float64 {
	if minimum <= 0 {
		return 1
	}
	if years <= 0 {
		return 0
	}
	score := years / minimum
	if score > 1 {
		return 1
	}
	return score
}
