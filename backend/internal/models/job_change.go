package models

import "time"

type JobChangeType string

const (
	ChangeTopChanged       JobChangeType = "TOP_CHANGED"
	ChangeDecisionChanged  JobChangeType = "DECISION_CHANGED"
	ChangeJobUpdated       JobChangeType = "JOB_UPDATED"
	ChangeRescoreCompleted JobChangeType = "RESCORE_COMPLETED"
	ChangeJobClosed        JobChangeType = "JOB_CLOSED"
)

type JobChange struct {
	JobID   int64          `json:"job_id"`
	Seq     int64          `json:"seq"`
	Type    JobChangeType  `json:"type"`
	Payload map[string]any `json:"payload"`
	Ts      time.Time      `json:"ts"`
}
