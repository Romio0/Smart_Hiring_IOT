package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

const maxJobBodyBytes = 1 << 20

type JobStore interface {
	Create(context.Context, *models.Job) error
	GetByID(context.Context, int64) (*models.Job, error)
	List(context.Context, repositories.JobFilter) ([]models.Job, int64, error)
	Update(context.Context, int64, repositories.JobPatch) (*models.Job, bool, error)
	Close(context.Context, int64) error
	Delete(context.Context, int64) (int64, error)
}

type JobCache interface {
	SyncCreateJob(context.Context, redis.JobSyncConfig) error
	SyncUpdateJob(context.Context, redis.JobSyncConfig, bool) error
	CloseJob(context.Context, int64) error
	DeleteJob(context.Context, int64) (int64, error)
	GetJobCounters(context.Context, int64) (*redis.JobCounters, error)
}
type RescorePublisher interface {
	PublishRescore(context.Context, kafka.RescoreMessage) error
}

type JobHandlers struct {
	repo             JobStore
	cache            JobCache
	rescorePublisher RescorePublisher
}

func NewJobHandlers(repo JobStore, caches ...JobCache) *JobHandlers {
	h := &JobHandlers{repo: repo}
	if len(caches) > 0 {
		h.cache = caches[0]
	}
	return h
}
func (h *JobHandlers) SetRescorePublisher(publisher RescorePublisher) {
	h.rescorePublisher = publisher
}

func (h *JobHandlers) RegisterInto(rh *RouteHandlers) {
	rh.CreateJob = http.HandlerFunc(h.CreateJob)
	rh.ListJobs = http.HandlerFunc(h.ListJobs)
	rh.GetJob = http.HandlerFunc(h.GetJob)
	rh.UpdateJob = http.HandlerFunc(h.UpdateJob)
	rh.CloseJob = http.HandlerFunc(h.CloseJob)
	rh.DeleteJob = http.HandlerFunc(h.DeleteJob)
	rh.RescoreJob = http.HandlerFunc(h.RescoreJob)
}

type jobRequest struct {
	JobID              int64                     `json:"job_id"`
	Title              string                    `json:"title"`
	Description        string                    `json:"description"`
	Location           *string                   `json:"location"`
	Remote             bool                      `json:"remote"`
	RequiredSkills     []models.SkillRequirement `json:"required_skills"`
	NiceToHaveSkills   []string                  `json:"nice_to_have_skills"`
	MinYearsExperience float64                   `json:"min_years_experience"`
	MinEducation       models.EducationLevel     `json:"min_education"`
	Weights            *models.ScoringWeights    `json:"weights"`
	TopN               *int16                    `json:"top_n"`
	BlindReview        bool                      `json:"blind_review"`
	ClosesAt           *string                   `json:"closes_at"`
}

type jobView struct {
	JobID              int64                     `json:"job_id"`
	Title              string                    `json:"title"`
	Description        string                    `json:"description"`
	Location           *string                   `json:"location"`
	Remote             bool                      `json:"remote"`
	RequiredSkills     []models.SkillRequirement `json:"required_skills"`
	NiceToHaveSkills   []string                  `json:"nice_to_have_skills"`
	MinYearsExperience float64                   `json:"min_years_experience"`
	MinEducation       models.EducationLevel     `json:"min_education"`
	Weights            models.ScoringWeights     `json:"weights"`
	TopN               int16                     `json:"top_n"`
	BlindReview        bool                      `json:"blind_review"`
	ClosesAt           *time.Time                `json:"closes_at"`
	Status             models.JobStatus          `json:"status"`
	Version            int32                     `json:"version"`
	Counters           jobCounters               `json:"counters"`
	ChangeSeq          int64                     `json:"change_seq"`
	CreatedAt          time.Time                 `json:"created_at"`
	UpdatedAt          time.Time                 `json:"updated_at"`
}

type jobCounters struct {
	Received    int `json:"received"`
	Scored      int `json:"scored"`
	KnockedOut  int `json:"knocked_out"`
	Shortlisted int `json:"shortlisted"`
}

func toJobView(j *models.Job) jobView {
	return jobView{JobID: j.JobID, Title: j.Title, Description: j.Description, Location: j.Location, Remote: j.Remote,
		RequiredSkills: j.Requirements.RequiredSkills, NiceToHaveSkills: j.Requirements.NiceToHaveSkills,
		MinYearsExperience: j.Requirements.MinYearsExperience, MinEducation: j.Requirements.MinEducation,
		Weights: j.Weights, TopN: j.TopN, BlindReview: j.BlindReview, ClosesAt: j.ClosesAt, Status: j.Status,
		Version: j.Version, Counters: jobCounters{}, ChangeSeq: 0, CreatedAt: j.CreatedAt, UpdatedAt: j.UpdatedAt}
}

func (h *JobHandlers) CreateJob(w http.ResponseWriter, r *http.Request) {
	var body jobRequest
	if !decodeJobJSON(w, r, &body) {
		return
	}
	job, err := body.toModel()
	if err != nil {
		writeJobValidationError(w, err)
		return
	}
	if err := h.repo.Create(r.Context(), &job); err != nil {
		switch {
		case errors.Is(err, repositories.ErrJobAlreadyExists):
			WriteError(w, http.StatusConflict, "JOB_ALREADY_EXISTS", "job already exists")
		case errors.Is(err, repositories.ErrInvalidInput):
			WriteError(w, http.StatusUnprocessableEntity, "INVALID_JOB", "invalid job")
		default:
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to create job")
		}
		return
	}
	if h.cache != nil {
		reqJSON, _ := json.Marshal(job.Requirements)
		weightsJSON, _ := json.Marshal(job.Weights)
		if err := h.cache.SyncCreateJob(r.Context(), redis.JobSyncConfig{JobID: job.JobID, Title: job.Title, Status: string(job.Status), Version: int(job.Version), RequirementsJSON: string(reqJSON), WeightsJSON: string(weightsJSON), TopN: int(job.TopN), BlindReview: job.BlindReview, ClosesAt: job.ClosesAt}); err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was saved but cache synchronization failed")
			return
		}
	}

	WriteJSON(w, http.StatusCreated, map[string]any{"status": "created", "job_id": job.JobID, "version": job.Version})
}

func (h *JobHandlers) ListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := repositories.JobFilter{Limit: 50, Offset: 0}
	if raw := strings.TrimSpace(q.Get("status")); raw != "" && !strings.EqualFold(raw, "all") {
		switch strings.ToUpper(raw) {
		case "OPEN":
			v := models.JobStatusOpen
			filter.Status = &v
		case "CLOSED":
			v := models.JobStatusClosed
			filter.Status = &v
		default:
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "status must be all, open, or closed")
			return
		}
	}
	if raw := q.Get("limit"); raw != "" {
		n, e := strconv.Atoi(raw)
		if e != nil || n < 1 || n > 500 {
			WriteError(w, 400, "VALIDATION_ERROR", "limit must be between 1 and 500")
			return
		}
		filter.Limit = n
	}
	if raw := q.Get("offset"); raw != "" {
		n, e := strconv.Atoi(raw)
		if e != nil || n < 0 {
			WriteError(w, 400, "VALIDATION_ERROR", "offset must be >= 0")
			return
		}
		filter.Offset = n
	}
	jobs, total, err := h.repo.List(r.Context(), filter)
	if err != nil {
		if errors.Is(err, repositories.ErrInvalidInput) {
			WriteError(w, 400, "VALIDATION_ERROR", "invalid job filters")
		} else {
			WriteError(w, 503, "UNAVAILABLE", "failed to list jobs")
		}
		return
	}
	views := make([]jobView, 0, len(jobs))
	for i := range jobs {
		view := toJobView(&jobs[i])
		if h.cache != nil {
			counters, err := h.countersFor(r.Context(), jobs[i].JobID)
			if err != nil {
				WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch job counters")
				return
			}
			view.Counters = jobCounters{
				Received:    counters.Funnel.Received,
				Scored:      counters.Funnel.Scored,
				KnockedOut:  counters.Funnel.KnockedOut,
				Shortlisted: counters.Funnel.Shortlisted,
			}
			view.ChangeSeq = counters.ChangeSeq
		}
		views = append(views, view)
	}
	WriteJSON(w, http.StatusOK, map[string]any{"total": total, "limit": filter.Limit, "offset": filter.Offset, "jobs": views})
}

func (h *JobHandlers) GetJob(w http.ResponseWriter, r *http.Request) {
	id, ok := jobIDFromPath(w, r)
	if !ok {
		return
	}
	job, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repositories.ErrJobNotFound) {
			WriteError(w, 404, "JOB_NOT_FOUND", "job not found")
		} else {
			WriteError(w, 503, "UNAVAILABLE", "failed to fetch job")
		}
		return
	}
	view := toJobView(job)
	if h.cache != nil {
		counters, err := h.countersFor(r.Context(), id)
		if err != nil {
			WriteError(w, 503, "UNAVAILABLE", "failed to fetch job counters")
			return
		}
		view.Counters = jobCounters{
			Received:    counters.Funnel.Received,
			Scored:      counters.Funnel.Scored,
			KnockedOut:  counters.Funnel.KnockedOut,
			Shortlisted: counters.Funnel.Shortlisted,
		}
		view.ChangeSeq = counters.ChangeSeq
	}
	WriteJSON(w, 200, view)
}

func (h *JobHandlers) RescoreJob(w http.ResponseWriter, r *http.Request) {
	id, ok := jobIDFromPath(w, r)
	if !ok {
		return
	}

	job, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repositories.ErrJobNotFound) {
			WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
		} else {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch job")
		}
		return
	}

	if h.rescorePublisher == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "rescore publisher is unavailable")
		return
	}

	if bumper, ok := h.repo.(jobVersionBumper); ok {
		job, err = bumper.BumpVersion(r.Context(), id)
		if err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to start rescore")
			return
		}
		if h.cache != nil {
			if err := h.cache.SyncUpdateJob(r.Context(), jobSyncConfig(job), false); err != nil {
				WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job version was bumped but cache synchronization failed")
				return
			}
		}
	}

	message := kafka.RescoreMessage{
		JobID:   job.JobID,
		Version: job.Version,
	}

	if err := h.rescorePublisher.PublishRescore(r.Context(), message); err != nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to publish rescore request")
		return
	}

	WriteJSON(w, http.StatusAccepted, map[string]any{
		"status":  "accepted",
		"job_id":  job.JobID,
		"version": job.Version,
	})
}

func (h *JobHandlers) UpdateJob(w http.ResponseWriter, r *http.Request) {
	id, ok := jobIDFromPath(w, r)
	if !ok {
		return
	}
	var raw map[string]json.RawMessage
	if !decodeJobJSON(w, r, &raw) {
		return
	}
	allowed := map[string]bool{"title": true, "description": true, "location": true, "remote": true, "required_skills": true, "nice_to_have_skills": true, "min_years_experience": true, "min_education": true, "weights": true, "top_n": true, "blind_review": true, "closes_at": true}
	for key := range raw {
		if !allowed[key] {
			WriteError(w, 400, "INVALID_BODY", "unknown field: "+key)
			return
		}
	}
	if len(raw) == 0 {
		WriteError(w, 400, "INVALID_BODY", "at least one field is required")
		return
	}
	var patch repositories.JobPatch
	if v, ok := raw["title"]; ok {
		if isJSONNull(v) {
			badJobField(w, "title")
			return
		}
		if err := json.Unmarshal(v, &patch.Title.Value); err != nil {
			badJobField(w, "title")
			return
		}
		patch.Title.Set = true
		patch.Title.Value = strings.TrimSpace(patch.Title.Value)
		if len(patch.Title.Value) < 1 || len(patch.Title.Value) > 200 {
			badJobField(w, "title")
			return
		}
	}
	if v, ok := raw["description"]; ok {
		if isJSONNull(v) {
			badJobField(w, "description")
			return
		}
		if err := json.Unmarshal(v, &patch.Description.Value); err != nil {
			badJobField(w, "description")
			return
		}
		patch.Description.Set = true
		patch.Description.Value = strings.TrimSpace(patch.Description.Value)
		if patch.Description.Value == "" {
			badJobField(w, "description")
			return
		}
	}
	if v, ok := raw["location"]; ok {
		patch.Location.Set = true
		if string(v) != "null" {
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				badJobField(w, "location")
				return
			}
			s = strings.TrimSpace(s)
			patch.Location.Value = &s
		}
	}
	if v, ok := raw["remote"]; ok {
		if isJSONNull(v) {
			badJobField(w, "remote")
			return
		}
		if err := json.Unmarshal(v, &patch.Remote.Value); err != nil {
			badJobField(w, "remote")
			return
		}
		patch.Remote.Set = true
	}
	if v, ok := raw["weights"]; ok {
		if isJSONNull(v) || unmarshalStrictJSON(v, &patch.Weights.Value) != nil {
			badJobField(w, "weights")
			return
		}
		patch.Weights.Set = true
		if err := validateWeights(patch.Weights.Value); err != nil {
			writeJobValidationError(w, err)
			return
		}
	}
	if v, ok := raw["top_n"]; ok {
		if isJSONNull(v) {
			badJobField(w, "top_n")
			return
		}
		if err := json.Unmarshal(v, &patch.TopN.Value); err != nil {
			badJobField(w, "top_n")
			return
		}
		patch.TopN.Set = true
		if patch.TopN.Value < 1 || patch.TopN.Value > 100 {
			badJobField(w, "top_n")
			return
		}
	}
	if v, ok := raw["blind_review"]; ok {
		if isJSONNull(v) {
			badJobField(w, "blind_review")
			return
		}
		if err := json.Unmarshal(v, &patch.BlindReview.Value); err != nil {
			badJobField(w, "blind_review")
			return
		}
		patch.BlindReview.Set = true
	}
	if v, ok := raw["closes_at"]; ok {
		patch.ClosesAt.Set = true
		if string(v) != "null" {
			var s string
			if json.Unmarshal(v, &s) != nil {
				badJobField(w, "closes_at")
				return
			}
			t, e := parseAPITime(s)
			if e != nil {
				badJobField(w, "closes_at")
				return
			}
			patch.ClosesAt.Value = &t
		}
	}
	// Requirements are one repository value; merge supplied requirement fields into the current value.
	reqKeys := []string{"required_skills", "nice_to_have_skills", "min_years_experience", "min_education"}
	reqChanged := false
	for _, k := range reqKeys {
		if _, ok := raw[k]; ok {
			reqChanged = true
		}
	}
	if reqChanged {
		current, err := h.repo.GetByID(r.Context(), id)
		if err != nil {
			if errors.Is(err, repositories.ErrJobNotFound) {
				WriteError(w, 404, "JOB_NOT_FOUND", "job not found")
			} else {
				WriteError(w, 503, "UNAVAILABLE", "failed to fetch job")
			}
			return
		}
		req := current.Requirements
		if v, ok := raw["required_skills"]; ok {
			if isJSONNull(v) || unmarshalStrictJSON(v, &req.RequiredSkills) != nil {
				badJobField(w, "required_skills")
				return
			}
			for i := range req.RequiredSkills {
				if req.RequiredSkills[i].Weight == 0 {
					req.RequiredSkills[i].Weight = 1
				}
			}
		}
		if v, ok := raw["nice_to_have_skills"]; ok {
			if isJSONNull(v) || json.Unmarshal(v, &req.NiceToHaveSkills) != nil {
				badJobField(w, "nice_to_have_skills")
				return
			}
		}
		if v, ok := raw["min_years_experience"]; ok {
			if isJSONNull(v) || json.Unmarshal(v, &req.MinYearsExperience) != nil {
				badJobField(w, "min_years_experience")
				return
			}
		}
		if v, ok := raw["min_education"]; ok {
			if isJSONNull(v) || json.Unmarshal(v, &req.MinEducation) != nil {
				badJobField(w, "min_education")
				return
			}
		}
		if err := validateRequirements(req); err != nil {
			writeJobValidationError(w, err)
			return
		}
		patch.Requirements.Set = true
		patch.Requirements.Value = req
	}
	updated, rescoring, err := h.repo.Update(r.Context(), id, patch)
	if err != nil {
		switch {
		case errors.Is(err, repositories.ErrJobNotFound):
			WriteError(w, 404, "JOB_NOT_FOUND", "job not found")
		case errors.Is(err, repositories.ErrInvalidInput):
			WriteError(w, 422, "INVALID_JOB", "invalid job")
		default:
			WriteError(w, 503, "UNAVAILABLE", "failed to update job")
		}
		return
	}
	if h.cache != nil {
		reqJSON, _ := json.Marshal(updated.Requirements)
		weightsJSON, _ := json.Marshal(updated.Weights)
		blind := updated.BlindReview
		if err := h.cache.SyncUpdateJob(r.Context(), redis.JobSyncConfig{JobID: id, Title: updated.Title, Status: string(updated.Status), Version: int(updated.Version), RequirementsJSON: string(reqJSON), WeightsJSON: string(weightsJSON), TopN: int(updated.TopN), BlindReviewUpdate: &blind, ClosesAt: updated.ClosesAt}, true); err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was updated but cache synchronization failed")
			return
		}
	}

	if rescoring {
		if h.rescorePublisher == nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was updated but rescore publisher is unavailable")
			return
		}

		message := kafka.RescoreMessage{
			JobID:   updated.JobID,
			Version: updated.Version,
		}

		if err := h.rescorePublisher.PublishRescore(r.Context(), message); err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was updated but rescore request could not be published")
			return
		}
	}

	WriteJSON(w, 200, map[string]any{"status": "updated", "job_id": id, "version": updated.Version, "rescoring": rescoring})
}

func (h *JobHandlers) CloseJob(w http.ResponseWriter, r *http.Request) {
	id, ok := jobIDFromPath(w, r)
	if !ok {
		return
	}
	err := h.repo.Close(r.Context(), id)
	if err != nil {
		if errors.Is(err, repositories.ErrJobNotFound) {
			WriteError(w, 404, "JOB_NOT_FOUND", "job not found")
		} else if errors.Is(err, repositories.ErrInvalidInput) {
			WriteError(w, 400, "VALIDATION_ERROR", "invalid job_id")
		} else {
			WriteError(w, 503, "UNAVAILABLE", "failed to close job")
		}
		return
	}
	if h.cache != nil {
		if err := h.cache.CloseJob(r.Context(), id); err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was closed but cache synchronization failed")
			return
		}
	}
	WriteJSON(w, 200, map[string]any{"status": "closed", "job_id": id})
}
func (h *JobHandlers) DeleteJob(w http.ResponseWriter, r *http.Request) {
	id, ok := jobIDFromPath(w, r)
	if !ok {
		return
	}
	n, err := h.repo.Delete(r.Context(), id)
	if err != nil {
		if errors.Is(err, repositories.ErrJobNotFound) {
			WriteError(w, 404, "JOB_NOT_FOUND", "job not found")
		} else if errors.Is(err, repositories.ErrInvalidInput) {
			WriteError(w, 400, "VALIDATION_ERROR", "invalid job_id")
		} else {
			WriteError(w, 503, "UNAVAILABLE", "failed to delete job")
		}
		return
	}
	if h.cache != nil {
		if _, err := h.cache.DeleteJob(r.Context(), id); err != nil && !errors.Is(err, redis.ErrJobNotFound) {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "job was deleted but cache cleanup failed")
			return
		}
	}
	WriteJSON(w, 200, map[string]any{"status": "deleted", "job_id": id, "applications_deleted": n})
}

func (b jobRequest) toModel() (models.Job, error) {
	job := models.Job{JobID: b.JobID, Title: strings.TrimSpace(b.Title), Description: strings.TrimSpace(b.Description), Location: b.Location, Remote: b.Remote, TopN: 10, BlindReview: b.BlindReview, Status: models.JobStatusOpen, Version: 1}
	if job.Location != nil {
		v := strings.TrimSpace(*job.Location)
		if len(v) > 120 {
			return job, fmt.Errorf("location")
		}
		job.Location = &v
	}
	if b.TopN != nil {
		job.TopN = *b.TopN
	}
	if b.Weights != nil {
		job.Weights = *b.Weights
	} else {
		job.Weights = models.ScoringWeights{Skills: .5, Experience: .2, Education: .1, TextSimilarity: .2}
	}
	job.Requirements = models.JobRequirements{RequiredSkills: b.RequiredSkills, NiceToHaveSkills: b.NiceToHaveSkills, MinYearsExperience: b.MinYearsExperience, MinEducation: b.MinEducation}
	for i := range job.Requirements.RequiredSkills {
		if job.Requirements.RequiredSkills[i].Weight == 0 {
			job.Requirements.RequiredSkills[i].Weight = 1
		}
	}
	if job.Requirements.NiceToHaveSkills == nil {
		job.Requirements.NiceToHaveSkills = []string{}
	}
	if job.Requirements.MinEducation == "" {
		job.Requirements.MinEducation = models.EducationNone
	}
	if b.ClosesAt != nil {
		t, e := parseAPITime(*b.ClosesAt)
		if e != nil {
			return job, fmt.Errorf("closes_at")
		}
		job.ClosesAt = &t
	}
	if job.JobID <= 0 || job.Title == "" || len(job.Title) > 200 || job.Description == "" {
		return job, fmt.Errorf("job")
	}
	if job.TopN < 1 || job.TopN > 100 {
		return job, fmt.Errorf("top_n")
	}
	if err := validateRequirements(job.Requirements); err != nil {
		return job, err
	}
	if err := validateWeights(job.Weights); err != nil {
		return job, err
	}
	return job, nil
}

func validateRequirements(r models.JobRequirements) error {
	if len(r.RequiredSkills) < 1 || len(r.RequiredSkills) > 30 || len(r.NiceToHaveSkills) > 30 || r.MinYearsExperience < 0 || math.IsNaN(r.MinYearsExperience) || math.IsInf(r.MinYearsExperience, 0) {
		return fmt.Errorf("requirements")
	}
	validEdu := map[models.EducationLevel]bool{models.EducationNone: true, models.EducationHighSchool: true, models.EducationBachelor: true, models.EducationMaster: true, models.EducationPhD: true}
	if !validEdu[r.MinEducation] {
		return fmt.Errorf("min_education")
	}
	seen := map[string]bool{}
	for _, s := range r.RequiredSkills {
		n := canonicalSkill(s.Name)
		if n == "" || s.Weight < 1 || s.Weight > 5 || seen[n] {
			return fmt.Errorf("required_skills")
		}
		seen[n] = true
	}
	seen = map[string]bool{}
	for _, s := range r.NiceToHaveSkills {
		n := canonicalSkill(s)
		if n == "" || seen[n] {
			return fmt.Errorf("nice_to_have_skills")
		}
		seen[n] = true
	}
	return nil
}
func validateWeights(w models.ScoringWeights) error {
	vals := []float64{w.Skills, w.Experience, w.Education, w.TextSimilarity}
	sum := 0.0
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
			return fmt.Errorf("weights")
		}
		sum += v
	}
	if math.Abs(sum-1) > .001 {
		return fmt.Errorf("weights")
	}
	return nil
}
func canonicalSkill(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "js":
		return "javascript"
	case "ts":
		return "typescript"
	case "k8s":
		return "kubernetes"
	case "postgres":
		return "postgresql"
	case "node", "node.js", "nodejs":
		return "nodejs"
	case "golang":
		return "go"
	case "c#", "csharp":
		return "csharp"
	}
	return s
}
func parseAPITime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if t, e := time.Parse(layout, s); e == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid time")
}
func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// unmarshalStrictJSON rejects unknown nested fields as well as trailing JSON values.
func unmarshalStrictJSON(raw json.RawMessage, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

func decodeJobJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			WriteError(w, 413, "BODY_TOO_LARGE", "request body too large")
		} else {
			WriteError(w, 400, "INVALID_JSON", "malformed JSON body")
		}
		return false
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		WriteError(w, 400, "INVALID_JSON", "request body must contain one JSON value")
		return false
	}
	return true
}
func jobIDFromPath(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, e := strconv.ParseInt(strings.TrimSpace(r.PathValue("job_id")), 10, 64)
	if e != nil || id <= 0 {
		WriteError(w, 400, "VALIDATION_ERROR", "job_id must be a positive integer")
		return 0, false
	}
	return id, true
}
func badJobField(w http.ResponseWriter, field string) {
	WriteError(w, 400, "VALIDATION_ERROR", "invalid "+field)
}
func writeJobValidationError(w http.ResponseWriter, err error) {
	code := "INVALID_JOB"
	if strings.Contains(err.Error(), "weights") {
		code = "INVALID_WEIGHTS"
	}
	WriteError(w, 422, code, "job validation failed: "+err.Error())
}
