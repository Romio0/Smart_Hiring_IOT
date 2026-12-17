package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

type applicationRepoStub struct {
	createErr     error
	createCalls   int
	created       *models.Application
	unreadable    *models.Application
	markFailedID  string
	markFailedErr error
	getApp        *models.Application
	getErr        error
	listApps      []models.Application
	listTotal     int64
	listErr       error
	listFilter    repositories.ApplicationFilter
	decisionID    string
	decision      models.ApplicationDecision
	decisionNote  *string
	decisionErr   error
	batchResult   *repositories.BatchApplicationResult
	batchErr      error
	batchJobID    int64
	batchApps     []*models.Application
}

func (s *applicationRepoStub) Create(_ context.Context, app *models.Application) error {
	s.createCalls++
	s.created = app.Clone()
	return s.createErr
}
func (s *applicationRepoStub) CreateUnreadableUpload(_ context.Context, app *models.Application) error {
	s.unreadable = app.Clone()
	return s.createErr
}
func (s *applicationRepoStub) GetByID(_ context.Context, id string) (*models.Application, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	if s.getApp == nil {
		return nil, repositories.ErrApplicationNotFound
	}
	return s.getApp.Clone(), nil
}
func (s *applicationRepoStub) ListByJob(_ context.Context, f repositories.ApplicationFilter) ([]models.Application, int64, error) {
	s.listFilter = f
	return s.listApps, s.listTotal, s.listErr
}
func (s *applicationRepoStub) ListForRescoring(context.Context, int64, int, int) ([]models.Application, error) {
	return nil, nil
}
func (s *applicationRepoStub) UpdateDecision(_ context.Context, id string, d models.ApplicationDecision, note *string) error {
	s.decisionID, s.decision, s.decisionNote = id, d, note
	return s.decisionErr
}
func (s *applicationRepoStub) MarkFailed(_ context.Context, id string) error {
	s.markFailedID = id
	return s.markFailedErr
}
func (s *applicationRepoStub) CreateBatch(_ context.Context, jobID int64, apps []*models.Application) (*repositories.BatchApplicationResult, error) {
	s.batchJobID, s.batchApps = jobID, apps
	if s.batchErr != nil {
		return nil, s.batchErr
	}
	if s.batchResult != nil {
		return s.batchResult, nil
	}
	return &repositories.BatchApplicationResult{Accepted: len(apps), Errors: []repositories.BatchApplicationError{}}, nil
}
func (s *applicationRepoStub) BatchUpdateScores(context.Context, []*models.Application) error {
	return nil
}

func newAppRequest(method, target, body string) *http.Request {
	return httptest.NewRequest(method, target, strings.NewReader(body))
}
func validApplicationJSON() string {
	return `{"application_id":"app-1","candidate":{"name":"Sara Ali","email":"sara@example.com"},"cv_text":"Backend developer with Go experience","skills":["go"],"years_experience":3,"education":"BACHELOR"}`
}
func decodeResponse(t *testing.T, rr *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON response %q: %v", rr.Body.String(), err)
	}
	return body
}

func TestCreateApplicationAccepted(t *testing.T) {
	repo := &applicationRepoStub{}
	h := NewApplicationHandlers(repo)
	req := newAppRequest(http.MethodPost, "/api/v1/jobs/12/applications", validApplicationJSON())
	req.SetPathValue("job_id", "12")
	rr := httptest.NewRecorder()
	h.CreateApplication(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	if repo.createCalls != 1 || repo.created == nil || repo.created.JobID != 12 || repo.created.ApplicationID != "app-1" {
		t.Fatalf("unexpected create call: %+v", repo.created)
	}
	if got := decodeResponse(t, rr)["application_id"]; got != "app-1" {
		t.Fatalf("application_id=%v", got)
	}
}

func TestCreateApplicationReplayAndValidation(t *testing.T) {
	t.Run("replay", func(t *testing.T) {
		repo := &applicationRepoStub{createErr: repositories.ErrApplicationReplay}
		h := NewApplicationHandlers(repo)
		req := newAppRequest(http.MethodPost, "/jobs/12/applications", validApplicationJSON())
		req.SetPathValue("job_id", "12")
		rr := httptest.NewRecorder()
		h.CreateApplication(rr, req)
		if rr.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if decodeResponse(t, rr)["duplicate"] != true {
			t.Fatalf("expected duplicate response: %s", rr.Body.String())
		}
	})
	t.Run("invalid email", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		body := strings.Replace(validApplicationJSON(), "sara@example.com", "not-an-email", 1)
		req := newAppRequest(http.MethodPost, "/jobs/12/applications", body)
		req.SetPathValue("job_id", "12")
		rr := httptest.NewRecorder()
		h.CreateApplication(rr, req)
		if rr.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if repo.createCalls != 0 {
			t.Fatal("repository called for invalid input")
		}
	})
}

func TestBatchApplications(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		repo := &applicationRepoStub{batchResult: &repositories.BatchApplicationResult{Accepted: 1, Duplicates: 1, Rejected: 1, Errors: []repositories.BatchApplicationError{{Index: 2, Code: "INVALID_EMAIL"}}}}
		h := NewApplicationHandlers(repo)
		body := `{"applications":[` + validApplicationJSON() + `,` + strings.Replace(validApplicationJSON(), `"app-1"`, `"app-2"`, 1) + `]}`
		req := newAppRequest(http.MethodPost, "/jobs/12/applications/batch", body)
		req.SetPathValue("job_id", "12")
		rr := httptest.NewRecorder()
		h.BatchApplications(rr, req)
		if rr.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if repo.batchJobID != 12 || len(repo.batchApps) != 2 {
			t.Fatalf("batch not forwarded correctly: job=%d len=%d", repo.batchJobID, len(repo.batchApps))
		}
		got := decodeResponse(t, rr)
		if got["accepted"] != float64(1) || got["duplicates"] != float64(1) {
			t.Fatalf("unexpected batch response: %#v", got)
		}
	})
	t.Run("over 1000 rejected before repository", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		var b strings.Builder
		b.WriteString(`{"applications":[`)
		for i := 0; i < 1001; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(validApplicationJSON())
		}
		b.WriteString(`]}`)
		req := newAppRequest(http.MethodPost, "/jobs/12/applications/batch", b.String())
		req.SetPathValue("job_id", "12")
		rr := httptest.NewRecorder()
		h.BatchApplications(rr, req)
		if rr.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d", rr.Code)
		}
		if repo.batchApps != nil {
			t.Fatal("repository should not be called for oversized batch")
		}
	})
}

func multipartUpload(t *testing.T, filename, content string) (*http.Request, string) {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	_ = writer.WriteField("name", "Sara Ali")
	_ = writer.WriteField("email", "sara@example.com")
	header := make(textproto.MIMEHeader)
	header.Set("Content-Disposition", `form-data; name="cv"; filename="`+filename+`"`)
	header.Set("Content-Type", "application/octet-stream")
	part, err := writer.CreatePart(header)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write([]byte(content))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs/12/applications/upload", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.SetPathValue("job_id", "12")
	return req, writer.FormDataContentType()
}

func TestUploadApplicationTXTAndUnreadablePDF(t *testing.T) {
	t.Run("txt", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		req, _ := multipartUpload(t, "cv.txt", "Go backend engineer")
		rr := httptest.NewRecorder()
		h.UploadApplication(rr, req)
		if rr.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if repo.created == nil || repo.created.CVText != "Go backend engineer" {
			t.Fatalf("TXT content not persisted: %+v", repo.created)
		}
	})
	t.Run("pdf saved as failed pending extraction", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		req, _ := multipartUpload(t, "cv.pdf", "%PDF-not-extracted")
		rr := httptest.NewRecorder()
		h.UploadApplication(rr, req)
		if rr.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if repo.unreadable == nil || repo.unreadable.ProcessingStatus != models.ProcessingStatusFailed || repo.markFailedID != repo.unreadable.ApplicationID {
			t.Fatalf("unreadable upload flow not called correctly: %+v", repo.unreadable)
		}
	})
}

func TestGetApplication(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		repo := &applicationRepoStub{getApp: &models.Application{ApplicationID: "app-1", JobID: 12, Name: "Sara", Email: "sara@example.com", Decision: models.DecisionNew}}
		h := NewApplicationHandlers(repo)
		req := newAppRequest(http.MethodGet, "/applications/app-1", "")
		req.SetPathValue("application_id", "app-1")
		rr := httptest.NewRecorder()
		h.GetApplication(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if decodeResponse(t, rr)["application_id"] != "app-1" {
			t.Fatalf("wrong application: %s", rr.Body.String())
		}
	})
	t.Run("not found", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		req := newAppRequest(http.MethodGet, "/applications/missing", "")
		req.SetPathValue("application_id", "missing")
		rr := httptest.NewRecorder()
		h.GetApplication(rr, req)
		if rr.Code != http.StatusNotFound {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
	})
}

func TestListApplicationsFiltersAndValidation(t *testing.T) {
	repo := &applicationRepoStub{listApps: []models.Application{{ApplicationID: "app-1", JobID: 12}}, listTotal: 1}
	h := NewApplicationHandlers(repo)
	req := newAppRequest(http.MethodGet, "/jobs/12/applications?decision=shortlisted&processing_status=scored&min_score=70&skill=go&skill=redis&knocked_out=false&q=sara&sort=applied_at&limit=25&offset=5", "")
	req.SetPathValue("job_id", "12")
	rr := httptest.NewRecorder()
	h.ListApplications(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	f := repo.listFilter
	if f.JobID != 12 || f.Limit != 25 || f.Offset != 5 || f.Sort != "applied_at" || f.Decision == nil || *f.Decision != models.DecisionShortlisted || f.ProcessingStatus == nil || *f.ProcessingStatus != models.ProcessingStatusScored || len(f.Skills) != 2 || f.KnockedOut == nil || *f.KnockedOut {
		t.Fatalf("filters not parsed correctly: %+v", f)
	}

	badReq := newAppRequest(http.MethodGet, "/jobs/12/applications?sort=sql", "")
	badReq.SetPathValue("job_id", "12")
	badRR := httptest.NewRecorder()
	h.ListApplications(badRR, badReq)
	if badRR.Code != http.StatusBadRequest {
		t.Fatalf("invalid sort status=%d", badRR.Code)
	}
}

func TestUpdateApplicationDecision(t *testing.T) {
	t.Run("updated", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		req := newAppRequest(http.MethodPatch, "/applications/app-1/decision", `{"decision":"SHORTLISTED","note":"strong candidate"}`)
		req.SetPathValue("application_id", "app-1")
		rr := httptest.NewRecorder()
		h.UpdateApplicationDecision(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
		}
		if repo.decisionID != "app-1" || repo.decision != models.DecisionShortlisted || repo.decisionNote == nil || *repo.decisionNote != "strong candidate" {
			t.Fatalf("decision not persisted: %+v", repo)
		}
	})
	t.Run("invalid decision", func(t *testing.T) {
		repo := &applicationRepoStub{}
		h := NewApplicationHandlers(repo)
		req := newAppRequest(http.MethodPatch, "/applications/app-1/decision", `{"decision":"MAYBE"}`)
		req.SetPathValue("application_id", "app-1")
		rr := httptest.NewRecorder()
		h.UpdateApplicationDecision(rr, req)
		if rr.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status=%d", rr.Code)
		}
		if repo.decisionID != "" {
			t.Fatal("repository called for invalid decision")
		}
	})
}

func TestApplicationHandlerErrorMapping(t *testing.T) {
	repo := &applicationRepoStub{createErr: errors.New("database unavailable")}
	h := NewApplicationHandlers(repo)
	req := newAppRequest(http.MethodPost, "/jobs/12/applications", validApplicationJSON())
	req.SetPathValue("job_id", strconv.Itoa(12))
	rr := httptest.NewRecorder()
	h.CreateApplication(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d", rr.Code)
	}
}

func TestApplicationInputUsesSubmittedAt(t *testing.T) {
	submitted := time.Date(2026, 12, 17, 12, 0, 0, 0, time.FixedZone("EET", 2*60*60))
	app, err := (applicationInput{Candidate: candidateInput{Name: "Sara", Email: "sara@example.com"}, CVText: "Go", SubmittedAt: &submitted}).toModel(12)
	if err != nil {
		t.Fatal(err)
	}
	if !app.AppliedAt.Equal(submitted.UTC()) {
		t.Fatalf("applied_at=%s want=%s", app.AppliedAt, submitted.UTC())
	}
}
