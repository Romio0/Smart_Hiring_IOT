package scoring

import (
	"regexp"
	"strings"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

var educationRank = map[models.EducationLevel]float64{
	models.EducationNone:       0,
	models.EducationHighSchool: 1,
	models.EducationBachelor:   2,
	models.EducationMaster:     3,
	models.EducationPhD:        4,
}

func NormalizeEducation(value string) models.EducationLevel {
	s := strings.ToUpper(strings.TrimSpace(value))
	s = strings.ReplaceAll(s, ".", "")
	s = strings.Join(strings.Fields(s), " ")

	switch s {
	case "HIGH_SCHOOL", "HIGHSCHOOL", "SECONDARY", "HIGH SCHOOL":
		return models.EducationHighSchool

	case "BACHELOR", "BACHELORS", "BACHELOR'S", "BSC", "BS", "BA", "BACHELOR OF SCIENCE", "BACHELOR OF ARTS":
		return models.EducationBachelor

	case "MASTER", "MASTERS", "MASTER'S", "MSC", "MS", "MA", "MBA", "MASTER OF SCIENCE", "MASTER OF ARTS", "MASTER OF BUSINESS ADMINISTRATION":
		return models.EducationMaster

	case "PHD", "DOCTORATE", "DOCTORAL":
		return models.EducationPhD

	default:
		return models.EducationNone
	}
}

func ExtractEducation(cvText string) models.EducationLevel {
	s := strings.ToLower(cvText)

	// Avoid treating an ongoing degree as a completed qualification.
	isPursuing := func(degree string) bool {
		pattern := `(?i)(pursuing|currently studying|studying|in progress|working towards|enrolled in)[^.\n]{0,60}` + degree
		matched, _ := regexp.MatchString(pattern, s)
		return matched
	}

	if (strings.Contains(s, "ph.d") ||
		strings.Contains(s, "phd") ||
		strings.Contains(s, "doctorate")) &&
		!isPursuing(`(ph\.?d|doctorate|doctoral)`) {
		return models.EducationPhD
	}

	if (strings.Contains(s, "master") ||
		strings.Contains(s, "m.sc") ||
		strings.Contains(s, "msc") ||
		strings.Contains(s, "mba")) &&
		!isPursuing(`(master|m\.?sc|mba)`) {
		return models.EducationMaster
	}

	if (strings.Contains(s, "bachelor") ||
		strings.Contains(s, "b.sc") ||
		strings.Contains(s, "bsc") ||
		strings.Contains(s, "undergraduate")) &&
		!isPursuing(`(bachelor|b\.?sc|undergraduate)`) {
		return models.EducationBachelor
	}

	if strings.Contains(s, "high school") ||
		strings.Contains(s, "secondary school") {
		return models.EducationHighSchool
	}

	return models.EducationNone
}

func educationScore(candidate, minimum models.EducationLevel) float64 {
	minRank := educationRank[minimum]

	if minRank == 0 {
		return 1
	}

	return clamp01(educationRank[candidate] / minRank)
}
