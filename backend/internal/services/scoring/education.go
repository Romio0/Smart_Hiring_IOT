package scoring

import "github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"

func educationRank(level models.EducationLevel) float64 {
	switch level {
	case models.EducationHighSchool:
		return 1
	case models.EducationBachelor:
		return 2
	case models.EducationMaster:
		return 3
	case models.EducationPhD:
		return 4
	default:
		return 0
	}
}
func CalculateEducation(candidate, minimum models.EducationLevel) float64 {
	min := educationRank(minimum)
	if min == 0 {
		return 1
	}
	score := educationRank(candidate) / min
	if score > 1 {
		return 1
	}
	return score
}
