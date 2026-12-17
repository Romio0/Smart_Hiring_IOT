package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/mail"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

const (
	maxApplicationBody = 1 << 20
	maxBatchBody       = 20 << 20
	maxUploadBytes     = 5 << 20
	maxCVTextLength    = 100000
)

type ApplicationProducer interface {
	PublishApplication(ctx context.Context, message kafka.ApplicationMessage) error
}

type ApplicationHandlers struct {
	repo     repositories.ApplicationRepository
	producer ApplicationProducer
}

func NewApplicationHandlers(repo repositories.ApplicationRepository) *ApplicationHandlers {
	return &ApplicationHandlers{repo: repo}
}

func (h *ApplicationHandlers) SetProducer(producer ApplicationProducer) {
	h.producer = producer
}

func (h *ApplicationHandlers) RegisterInto(r *RouteHandlers) {
	r.CreateApplication = http.HandlerFunc(h.CreateApplication)
	r.UploadApplication = http.HandlerFunc(h.UploadApplication)
	r.BatchApplications = http.HandlerFunc(h.BatchApplications)
	r.GetApplication = http.HandlerFunc(h.GetApplication)
	r.ListApplications = http.HandlerFunc(h.ListApplications)
	r.UpdateApplicationDecision = http.HandlerFunc(h.UpdateApplicationDecision)
}

func (h *ApplicationHandlers) publishCreatedApplication(r *http.Request, app *models.Application) {
	if h.producer == nil || app == nil {
		return
	}

	var phone string
	if app.Phone != nil {
		phone = *app.Phone
	}
	var location string
	if app.Location != nil {
		location = *app.Location
	}
	var yearsExp *float64
	if app.YearsExperience > 0 {
		v := app.YearsExperience
		yearsExp = &v
	}
	appliedAt := app.AppliedAt
	if appliedAt.IsZero() {
		appliedAt = time.Now().UTC()
	}

	msg := kafka.ApplicationMessage{
		ApplicationID: app.ApplicationID,
		Candidate: kafka.Candidate{
			Name:     app.Name,
			Email:    app.Email,
			Phone:    phone,
			Location: location,
		},
		CVText:          app.CVText,
		Skills:          app.Skills,
		YearsExperience: yearsExp,
		Education:       string(app.Education),
		SubmittedAt:     &appliedAt,
		JobID:           app.JobID,
		ReceivedAt:      time.Now().UTC(),
	}

	if err := h.producer.PublishApplication(r.Context(), msg); err != nil {
		log.Printf("publish application %s to kafka: %v", app.ApplicationID, err)
	}
}

type candidateInput struct {
	Name     string  `json:"name"`
	Email    string  `json:"email"`
	Phone    *string `json:"phone"`
	Location *string `json:"location"`
}

type applicationInput struct {
	ApplicationID   string                `json:"application_id"`
	Candidate       candidateInput        `json:"candidate"`
	CVText          string                `json:"cv_text"`
	Skills          []string              `json:"skills"`
	YearsExperience *float64              `json:"years_experience"`
	Education       models.EducationLevel `json:"education"`
	SubmittedAt     *time.Time            `json:"submitted_at"`
}

func (in applicationInput) toModel(jobID int64) (*models.Application, error) {
	name := strings.TrimSpace(in.Candidate.Name)
	email := strings.TrimSpace(in.Candidate.Email)
	if name == "" || utf8.RuneCountInString(name) > 120 {
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_APPLICATION"}
	}
	parsed, err := mail.ParseAddress(email)
	if err != nil || parsed.Address != email || strings.ContainsAny(email, " \r\n\t") {
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_EMAIL"}
	}
	if strings.TrimSpace(in.CVText) == "" {
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_APPLICATION"}
	}
	if utf8.RuneCountInString(in.CVText) > maxCVTextLength {
		return nil, &repositories.ApplicationValidationError{Code: "CV_TOO_LARGE"}
	}
	years := 0.0
	if in.YearsExperience != nil {
		years = *in.YearsExperience
	}
	if years < 0 || years > 60 {
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_EXPERIENCE"}
	}
	education := in.Education
	if education == "" {
		education = models.EducationNone
	}
	switch education {
	case models.EducationNone, models.EducationHighSchool, models.EducationBachelor, models.EducationMaster, models.EducationPhD:
	default:
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_EDUCATION"}
	}
	id := strings.TrimSpace(in.ApplicationID)
	if utf8.RuneCountInString(id) > 64 {
		return nil, &repositories.ApplicationValidationError{Code: "INVALID_APPLICATION"}
	}
	appliedAt := time.Now().UTC()
	if in.SubmittedAt != nil {
		appliedAt = in.SubmittedAt.UTC()
	}
	return &models.Application{
		ApplicationID:    id,
		JobID:            jobID,
		Name:             name,
		Email:            email,
		Phone:            cleanOptional(in.Candidate.Phone),
		Location:         cleanOptional(in.Candidate.Location),
		CVText:           in.CVText,
		Skills:           in.Skills,
		YearsExperience:  years,
		Education:        education,
		ProcessingStatus: models.ProcessingStatusQueued,
		Decision:         models.DecisionNew,
		AppliedAt:        appliedAt,
	}, nil
}

func cleanOptional(value *string) *string {
	if value == nil {
		return nil
	}
	cleaned := strings.TrimSpace(*value)
	if cleaned == "" {
		return nil
	}
	return &cleaned
}

func parseApplicationJobID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil || id <= 0 {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "job_id must be a positive integer")
		return 0, false
	}
	return id, true
}

func decodeApplicationJSON(w http.ResponseWriter, r *http.Request, dst any, limit int64) bool {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			WriteError(w, http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE", "request body exceeds the allowed size")
		} else {
			WriteError(w, http.StatusBadRequest, "INVALID_JSON", "malformed JSON request body")
		}
		return false
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		WriteError(w, http.StatusBadRequest, "INVALID_BODY", "request must contain exactly one JSON value")
		return false
	}
	return true
}

func (h *ApplicationHandlers) CreateApplication(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	jobID, ok := parseApplicationJobID(w, r)
	if !ok {
		return
	}
	var input applicationInput
	if !decodeApplicationJSON(w, r, &input, maxApplicationBody) {
		return
	}
	app, err := input.toModel(jobID)
	if err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	if err := h.repo.Create(r.Context(), app); err != nil {
		if errors.Is(err, repositories.ErrApplicationReplay) {
			WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID, "duplicate": true})
			return
		}
		writeApplicationRepoError(w, err)
		return
	}
	h.publishCreatedApplication(r, app)
	WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID})
}

func (h *ApplicationHandlers) BatchApplications(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	jobID, ok := parseApplicationJobID(w, r)
	if !ok {
		return
	}
	var body struct {
		Applications []applicationInput `json:"applications"`
	}
	if !decodeApplicationJSON(w, r, &body, maxBatchBody) {
		return
	}
	if len(body.Applications) == 0 {
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_APPLICATION", "applications must not be empty")
		return
	}
	if len(body.Applications) > 1000 {
		WriteError(w, http.StatusRequestEntityTooLarge, "BATCH_TOO_LARGE", "batch may contain at most 1000 applications")
		return
	}
	applications := make([]*models.Application, len(body.Applications))
	for i, input := range body.Applications {
		app, err := input.toModel(jobID)
		if err != nil {
			app = &models.Application{
				ApplicationID:    strings.TrimSpace(input.ApplicationID),
				JobID:            jobID,
				Name:             strings.TrimSpace(input.Candidate.Name),
				Email:            strings.TrimSpace(input.Candidate.Email),
				Phone:            cleanOptional(input.Candidate.Phone),
				Location:         cleanOptional(input.Candidate.Location),
				CVText:           input.CVText,
				Skills:           input.Skills,
				Education:        input.Education,
				ProcessingStatus: models.ProcessingStatusQueued,
				Decision:         models.DecisionNew,
			}
			if input.YearsExperience != nil {
				app.YearsExperience = *input.YearsExperience
			}
			if input.SubmittedAt != nil {
				app.AppliedAt = input.SubmittedAt.UTC()
			}
		}
		applications[i] = app
	}
	result, err := h.repo.CreateBatch(r.Context(), jobID, applications)
	if err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	WriteJSON(w, http.StatusAccepted, result)
}

func (h *ApplicationHandlers) UploadApplication(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	jobID, ok := parseApplicationJobID(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadBytes+(1<<20))
	if err := r.ParseMultipartForm(maxUploadBytes); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			WriteError(w, http.StatusRequestEntityTooLarge, "CV_TOO_LARGE", "uploaded file exceeds 5 MB")
		} else {
			WriteError(w, http.StatusBadRequest, "INVALID_BODY", "invalid multipart upload")
		}
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}
	file, header, err := r.FormFile("cv")
	if err != nil {
		WriteError(w, http.StatusBadRequest, "INVALID_BODY", "cv file is required")
		return
	}
	defer file.Close()
	if header.Size > maxUploadBytes {
		WriteError(w, http.StatusRequestEntityTooLarge, "CV_TOO_LARGE", "uploaded file exceeds 5 MB")
		return
	}
	ext := strings.ToLower(filepath.Ext(header.Filename))
	if ext != ".txt" && ext != ".pdf" && ext != ".docx" {
		WriteError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_CV_TYPE", "only PDF, DOCX and TXT files are supported")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxUploadBytes+1))
	if err != nil {
		WriteError(w, http.StatusBadRequest, "INVALID_BODY", "cannot read uploaded file")
		return
	}
	if len(raw) > maxUploadBytes {
		WriteError(w, http.StatusRequestEntityTooLarge, "CV_TOO_LARGE", "uploaded file exceeds 5 MB")
		return
	}
	input := applicationInput{
		ApplicationID: r.FormValue("application_id"),
		Candidate: candidateInput{
			Name:     r.FormValue("name"),
			Email:    r.FormValue("email"),
			Phone:    optionalMultipartValue(r.MultipartForm, "phone"),
			Location: optionalMultipartValue(r.MultipartForm, "location"),
		},
	}
	if ext == ".txt" {
		if !utf8.Valid(raw) {
			WriteError(w, http.StatusUnprocessableEntity, "UNREADABLE_CV", "TXT file must contain valid UTF-8 text")
			return
		}
		input.CVText = string(raw)
		app, err := input.toModel(jobID)
		if err != nil {
			writeApplicationRepoError(w, err)
			return
		}
		if err := h.repo.Create(r.Context(), app); err != nil {
			if errors.Is(err, repositories.ErrApplicationReplay) {
				WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID, "duplicate": true})
				return
			}
			writeApplicationRepoError(w, err)
			return
		}
		h.publishCreatedApplication(r, app)
		WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID})
		return
	}

	app := &models.Application{
		ApplicationID:    strings.TrimSpace(input.ApplicationID),
		JobID:            jobID,
		Name:             strings.TrimSpace(input.Candidate.Name),
		Email:            strings.TrimSpace(input.Candidate.Email),
		Phone:            cleanOptional(input.Candidate.Phone),
		Location:         cleanOptional(input.Candidate.Location),
		ProcessingStatus: models.ProcessingStatusFailed,
		Decision:         models.DecisionNew,
		AppliedAt:        time.Now().UTC(),
	}
	if app.ApplicationID == "" {
		app.ApplicationID = fmt.Sprintf("upload-%d", time.Now().UnixNano())
	}
	if app.Name == "" || utf8.RuneCountInString(app.Name) > 120 {
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_APPLICATION", "candidate name is required and must not exceed 120 characters")
		return
	}
	parsed, parseErr := mail.ParseAddress(app.Email)
	if parseErr != nil || parsed.Address != app.Email {
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_EMAIL", "a valid candidate email is required")
		return
	}
	if err := h.repo.CreateUnreadableUpload(r.Context(), app); err != nil {
		if errors.Is(err, repositories.ErrApplicationReplay) {
			WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID, "duplicate": true})
			return
		}
		writeApplicationRepoError(w, err)
		return
	}
	if err := h.repo.MarkFailed(r.Context(), app.ApplicationID); err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	WriteJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "application_id": app.ApplicationID, "processing_status": models.ProcessingStatusFailed})
}

func optionalMultipartValue(form *multipart.Form, key string) *string {
	if form == nil || len(form.Value[key]) == 0 {
		return nil
	}
	return cleanOptional(&form.Value[key][0])
}

func (h *ApplicationHandlers) GetApplication(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	id := strings.TrimSpace(r.PathValue("application_id"))
	if id == "" {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "application_id is required")
		return
	}
	app, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, applicationView(app, nil))
}

func (h *ApplicationHandlers) ListApplications(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	jobID, ok := parseApplicationJobID(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := repositories.ApplicationFilter{JobID: jobID, Limit: 50, Sort: "score"}
	if value := q.Get("limit"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > 500 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "limit must be between 1 and 500")
			return
		}
		filter.Limit = n
	}
	if value := q.Get("offset"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "offset must be zero or greater")
			return
		}
		filter.Offset = n
	}
	if value := strings.ToUpper(strings.TrimSpace(q.Get("decision"))); value != "" && value != "ALL" {
		d := models.ApplicationDecision(value)
		switch d {
		case models.DecisionNew, models.DecisionShortlisted, models.DecisionRejected, models.DecisionHired:
		default:
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid decision filter")
			return
		}
		filter.Decision = &d
	}
	if value := strings.ToUpper(strings.TrimSpace(q.Get("processing_status"))); value != "" && value != "ALL" {
		s := models.ProcessingStatus(value)
		switch s {
		case models.ProcessingStatusQueued, models.ProcessingStatusScored, models.ProcessingStatusFailed:
		default:
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid processing_status filter")
			return
		}
		filter.ProcessingStatus = &s
	}
	if value := q.Get("min_score"); value != "" {
		n, err := strconv.ParseFloat(value, 64)
		if err != nil || n < 0 || n > 100 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "min_score must be between 0 and 100")
			return
		}
		filter.MinScore = n
	}
	if value := strings.ToLower(strings.TrimSpace(q.Get("knocked_out"))); value != "" && value != "all" {
		b, err := strconv.ParseBool(value)
		if err != nil {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "knocked_out must be true, false, or all")
			return
		}
		filter.KnockedOut = &b
	}
	filter.Skills = q["skill"]
	filter.Q = strings.TrimSpace(q.Get("q"))
	filter.Sort = strings.TrimSpace(q.Get("sort"))
	if filter.Sort == "" {
		filter.Sort = "score"
	}
	if filter.Sort != "score" && filter.Sort != "applied_at" && filter.Sort != "name" {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "sort must be score, applied_at, or name")
		return
	}
	apps, total, err := h.repo.ListByJob(r.Context(), filter)
	if err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	views := make([]map[string]any, 0, len(apps))
	for i := range apps {
		views = append(views, applicationView(&apps[i], nil))
	}
	WriteJSON(w, http.StatusOK, map[string]any{"job_id": jobID, "total": total, "limit": filter.Limit, "offset": filter.Offset, "applications": views})
}

func (h *ApplicationHandlers) UpdateApplicationDecision(w http.ResponseWriter, r *http.Request) {
	if h.repo == nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository is unavailable")
		return
	}
	id := strings.TrimSpace(r.PathValue("application_id"))
	if id == "" {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "application_id is required")
		return
	}
	var body struct {
		Decision models.ApplicationDecision `json:"decision"`
		Note     *string                    `json:"note"`
	}
	if !decodeApplicationJSON(w, r, &body, 16<<10) {
		return
	}
	switch body.Decision {
	case models.DecisionNew, models.DecisionShortlisted, models.DecisionRejected, models.DecisionHired:
	default:
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_DECISION", "decision must be NEW, SHORTLISTED, REJECTED, or HIRED")
		return
	}
	if body.Note != nil && utf8.RuneCountInString(*body.Note) > 2000 {
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_DECISION_NOTE", "decision note must not exceed 2000 characters")
		return
	}
	if err := h.repo.UpdateDecision(r.Context(), id, body.Decision, cleanOptional(body.Note)); err != nil {
		writeApplicationRepoError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"status": "updated", "application_id": id, "decision": body.Decision})
}

func applicationView(a *models.Application, rank *int64) map[string]any {
	return map[string]any{
		"application_id":    a.ApplicationID,
		"job_id":            a.JobID,
		"candidate":         map[string]any{"name": a.Name, "email": a.Email, "phone": a.Phone, "location": a.Location},
		"skills":            a.Skills,
		"years_experience":  a.YearsExperience,
		"education":         a.Education,
		"processing_status": a.ProcessingStatus,
		"score":             a.Score,
		"rank":              rank,
		"breakdown":         a.Breakdown,
		"matched_skills":    a.MatchedSkills,
		"missing_skills":    a.MissingSkills,
		"knocked_out":       a.KnockedOut,
		"decision":          a.Decision,
		"job_version":       a.JobVersion,
		"scored_version":    a.ScoredVersion,
		"applied_at":        a.AppliedAt,
		"scored_at":         a.ScoredAt,
	}
}

func writeApplicationRepoError(w http.ResponseWriter, err error) {
	var validation *repositories.ApplicationValidationError
	switch {
	case errors.Is(err, repositories.ErrJobNotFound):
		WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
	case errors.Is(err, repositories.ErrApplicationNotFound):
		WriteError(w, http.StatusNotFound, "APPLICATION_NOT_FOUND", "application not found")
	case errors.Is(err, repositories.ErrJobClosed):
		WriteError(w, http.StatusConflict, "JOB_CLOSED", "job is closed")
	case errors.Is(err, repositories.ErrDuplicateApplication):
		WriteError(w, http.StatusConflict, "DUPLICATE_APPLICATION", "candidate already applied to this job")
	case errors.Is(err, repositories.ErrApplicationAlreadyExists):
		WriteError(w, http.StatusConflict, "DUPLICATE_APPLICATION", "application_id already exists")
	case errors.As(err, &validation):
		WriteError(w, http.StatusUnprocessableEntity, validation.Code, "invalid application")
	case errors.Is(err, repositories.ErrInvalidInput):
		WriteError(w, http.StatusUnprocessableEntity, "INVALID_APPLICATION", "invalid application input")
	case errors.Is(err, repositories.ErrBatchTooLarge):
		WriteError(w, http.StatusRequestEntityTooLarge, "BATCH_TOO_LARGE", "batch exceeds 1000 applications")
	default:
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application repository unavailable")
	}
}
