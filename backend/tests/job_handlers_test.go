package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

type fakeRescorePublisher struct {
	messages []kafka.RescoreMessage
}

func (p *fakeRescorePublisher) PublishRescore(_ context.Context, m kafka.RescoreMessage) error {
	p.messages = append(p.messages, m)
	return nil
}

type fakeJobStore struct {
	jobs      map[int64]models.Job
	createErr error
}

func (f *fakeJobStore) Create(_ context.Context, j *models.Job) error {
	if f.createErr != nil {
		return f.createErr
	}
	if _, ok := f.jobs[j.JobID]; ok {
		return repositories.ErrJobAlreadyExists
	}
	j.Version = 1
	j.Status = models.JobStatusOpen
	f.jobs[j.JobID] = *j
	return nil
}
func (f *fakeJobStore) GetByID(_ context.Context, id int64) (*models.Job, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, repositories.ErrJobNotFound
	}
	return &j, nil
}
func (f *fakeJobStore) List(_ context.Context, filter repositories.JobFilter) ([]models.Job, int64, error) {
	out := []models.Job{}
	for _, j := range f.jobs {
		if filter.Status == nil || j.Status == *filter.Status {
			out = append(out, j)
		}
	}
	return out, int64(len(out)), nil
}
func (f *fakeJobStore) Update(_ context.Context, id int64, p repositories.JobPatch) (*models.Job, bool, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, false, repositories.ErrJobNotFound
	}

	if p.Title.Set {
		j.Title = p.Title.Value
	}

	if p.Description.Set {
		j.Description = p.Description.Value
	}

	if p.Weights.Set {
		j.Weights = p.Weights.Value
	}

	if p.Requirements.Set {
		j.Requirements = p.Requirements.Value
	}

	// These fields affect scoring and require rescoring.
	rescoring := p.Description.Set ||
		p.Weights.Set ||
		p.Requirements.Set

	if rescoring {
		j.Version++
	}

	f.jobs[id] = j

	return &j, rescoring, nil
}
func (f *fakeJobStore) Close(_ context.Context, id int64) error {
	j, ok := f.jobs[id]
	if !ok {
		return repositories.ErrJobNotFound
	}
	j.Status = models.JobStatusClosed
	f.jobs[id] = j
	return nil
}
func (f *fakeJobStore) Delete(_ context.Context, id int64) (int64, error) {
	if _, ok := f.jobs[id]; !ok {
		return 0, repositories.ErrJobNotFound
	}
	delete(f.jobs, id)
	return 0, nil
}

func TestCreateJobHandlerContract(t *testing.T) {
	repo := &fakeJobStore{jobs: map[int64]models.Job{}}
	h := handlers.NewJobHandlers(repo)
	body := `{"job_id":2001,"title":"Backend Engineer","description":"Kafka and Redis","required_skills":[{"name":"golang","must_have":true}],"min_education":"BACHELOR"}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
	h.CreateJob(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["status"] != "created" || got["job_id"] != float64(2001) || got["version"] != float64(1) {
		t.Fatalf("unexpected response: %#v", got)
	}
	if repo.jobs[2001].Requirements.RequiredSkills[0].Weight != 1 {
		t.Fatal("omitted skill weight should default to 1")
	}
}

func TestCreateJobRejectsInvalidWeights(t *testing.T) {
	h := handlers.NewJobHandlers(&fakeJobStore{jobs: map[int64]models.Job{}})
	body := `{"job_id":2001,"title":"Backend Engineer","description":"Kafka","required_skills":[{"name":"go","weight":2}],"weights":{"skills":0.5,"experience":0.2,"education":0.1,"text_similarity":0.5}}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
	h.CreateJob(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d", rec.Code)
	}
}

func TestGetJobNotFound(t *testing.T) {
	h := handlers.NewJobHandlers(&fakeJobStore{jobs: map[int64]models.Job{}})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/2001", nil)
	req.SetPathValue("job_id", "2001")
	h.GetJob(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestCreateJobMapsDuplicate(t *testing.T) {
	h := handlers.NewJobHandlers(&fakeJobStore{jobs: map[int64]models.Job{}, createErr: repositories.ErrJobAlreadyExists})
	body := `{"job_id":2001,"title":"Backend Engineer","description":"Kafka","required_skills":[{"name":"go"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
	h.CreateJob(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
}

func TestListJobsHandlerPaginationDefaults(t *testing.T) {
	repo := &fakeJobStore{jobs: map[int64]models.Job{}}
	repo.jobs[2001] = models.Job{JobID: 2001, Title: "Backend", Description: "Kafka", Status: models.JobStatusOpen}
	h := handlers.NewJobHandlers(repo)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
	h.ListJobs(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var got struct {
		Total  int              `json:"total"`
		Limit  int              `json:"limit"`
		Offset int              `json:"offset"`
		Jobs   []map[string]any `json:"jobs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Total != 1 || got.Limit != 50 || got.Offset != 0 || len(got.Jobs) != 1 {
		t.Fatalf("unexpected list response: %#v", got)
	}
}

func TestUpdateJobScoringFieldsIncrementsVersion(t *testing.T) {
	repo := &fakeJobStore{jobs: map[int64]models.Job{2001: {JobID: 2001, Title: "Backend", Description: "Old", Version: 1, Requirements: models.JobRequirements{RequiredSkills: []models.SkillRequirement{{Name: "go", Weight: 1}}, MinEducation: models.EducationNone}}}}
	h := handlers.NewJobHandlers(repo)
	publisher := &fakeRescorePublisher{}
	h.SetRescorePublisher(publisher)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPatch, "/api/v1/jobs/2001", strings.NewReader(`{"description":"New description"}`))
	req.SetPathValue("job_id", "2001")
	h.UpdateJob(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["version"] != float64(2) || got["rescoring"] != true {
		t.Fatalf("unexpected update response: %#v", got)
	}
	if len(publisher.messages) != 1 || publisher.messages[0].Version != 2 {
		t.Fatalf("expected one rescore message for version 2, got %#v", publisher.messages)
	}
}

func TestCloseJobIsIdempotentAtHandlerBoundary(t *testing.T) {
	repo := &fakeJobStore{jobs: map[int64]models.Job{2001: {JobID: 2001, Status: models.JobStatusOpen}}}
	h := handlers.NewJobHandlers(repo)
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs/2001/close", nil)
		req.SetPathValue("job_id", "2001")
		h.CloseJob(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("attempt %d: expected 200, got %d", i+1, rec.Code)
		}
	}
}

func TestUpdateJobRejectsNullForNonNullableFields(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{name: "title", body: `{"title":null}`},
		{name: "description", body: `{"description":null}`},
		{name: "remote", body: `{"remote":null}`},
		{name: "weights", body: `{"weights":null}`},
		{name: "top_n", body: `{"top_n":null}`},
		{name: "blind_review", body: `{"blind_review":null}`},
		{name: "required_skills", body: `{"required_skills":null}`},
		{name: "nice_to_have_skills", body: `{"nice_to_have_skills":null}`},
		{name: "min_years_experience", body: `{"min_years_experience":null}`},
		{name: "min_education", body: `{"min_education":null}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeJobStore{jobs: map[int64]models.Job{
				2001: {
					JobID:       2001,
					Title:       "Backend",
					Description: "Build APIs",
					Version:     1,
					Requirements: models.JobRequirements{
						RequiredSkills: []models.SkillRequirement{{Name: "go", Weight: 1}},
						MinEducation:   models.EducationNone,
					},
				},
			}}
			h := handlers.NewJobHandlers(repo)
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPatch, "/api/v1/jobs/2001", strings.NewReader(tc.body))
			req.SetPathValue("job_id", "2001")

			h.UpdateJob(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for %s=null, got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestUpdateJobRejectsUnknownNestedFields(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "weights",
			body: `{"weights":{"skills":0.5,"experience":0.2,"education":0.1,"text_similarity":0.2,"unexpected":1}}`,
		},
		{
			name: "required_skills",
			body: `{"required_skills":[{"name":"go","weight":1,"unexpected":true}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeJobStore{jobs: map[int64]models.Job{
				2001: {
					JobID:       2001,
					Title:       "Backend",
					Description: "Build APIs",
					Version:     1,
					Requirements: models.JobRequirements{
						RequiredSkills: []models.SkillRequirement{{Name: "go", Weight: 1}},
						MinEducation:   models.EducationNone,
					},
				},
			}}
			h := handlers.NewJobHandlers(repo)
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPatch, "/api/v1/jobs/2001", strings.NewReader(tc.body))
			req.SetPathValue("job_id", "2001")

			h.UpdateJob(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for unknown nested %s field, got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}
