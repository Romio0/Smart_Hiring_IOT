package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Candidate represents the candidate information.
type Candidate struct {
	Name     string `json:"name"`
	Email    string `json:"email"`
	Phone    string `json:"phone,omitempty"`
	Location string `json:"location,omitempty"`
}

// ApplicationMessage represents an application event sent to Kafka.
type ApplicationMessage struct {
	ApplicationID   string     `json:"application_id"`
	Candidate       Candidate  `json:"candidate"`
	CVText          string     `json:"cv_text"`
	Skills          []string   `json:"skills,omitempty"`
	YearsExperience *float64   `json:"years_experience,omitempty"`
	Education       string     `json:"education,omitempty"`
	SubmittedAt     *time.Time `json:"submitted_at,omitempty"`

	JobID      int64     `json:"job_id"`
	ReceivedAt time.Time `json:"received_at"`
}

// Validate checks required application message fields.
func (m ApplicationMessage) Validate() error {
	if m.ApplicationID == "" {
		return errors.New("application_id is required")
	}
	if len(m.ApplicationID) > 64 {
		return errors.New("application_id must not exceed 64 characters")
	}
	if m.Candidate.Name == "" {
		return errors.New("candidate.name is required")
	}
	if len(m.Candidate.Name) > 120 {
		return errors.New("candidate.name must not exceed 120 characters")
	}
	if m.Candidate.Email == "" {
		return errors.New("candidate.email is required")
	}
	if m.CVText == "" {
		return errors.New("cv_text is required")
	}
	if len(m.CVText) > 100000 {
		return errors.New("cv_text must not exceed 100000 characters")
	}
	if m.JobID <= 0 {
		return errors.New("job_id must be positive")
	}
	if m.YearsExperience != nil &&
		(*m.YearsExperience < 0 || *m.YearsExperience > 60) {
		return errors.New("years_experience must be between 0 and 60")
	}
	if m.ReceivedAt.IsZero() {
		return errors.New("received_at is required")
	}
	return nil
}

// EncodeApplicationMessage converts an application message to JSON.
func EncodeApplicationMessage(m ApplicationMessage) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("invalid application message: %w", err)
	}

	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode application message: %w", err)
	}
	return data, nil
}

// DecodeApplicationMessage converts JSON into an application message.
func DecodeApplicationMessage(data []byte) (ApplicationMessage, error) {
	var m ApplicationMessage

	if err := json.Unmarshal(data, &m); err != nil {
		return m, fmt.Errorf("decode application message: %w", err)
	}

	if err := m.Validate(); err != nil {
		return m, fmt.Errorf("invalid application message: %w", err)
	}
	return m, nil
}
