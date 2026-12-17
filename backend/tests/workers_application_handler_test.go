package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/workers"
)

type fakeScoringApplicationRepo struct {
	app *models.Application

	getErr  error
	saveErr error
	failErr error

	saved      []*models.Application
	markFailed int
}

func (f *fakeScoringApplicationRepo) GetByID(
	_ context.Context,
	_ string,
) (*models.Application, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	if f.app == nil {
		return nil, errors.New("application not found")
	}
	return f.app.Clone(), nil
}

func (f *fakeScoringApplicationRepo) BatchUpdateScores(
	_ context.Context,
	apps []*models.Application,
) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	for _, app := range apps {
		f.saved = append(f.saved, app.Clone())
	}
	return nil
}

func (f *fakeScoringApplicationRepo) MarkFailed(
	_ context.Context,
	_ string,
) error {
	f.markFailed++
	return f.failErr
}

type fakeScoringJobRepo struct {
	job *models.Job
	err error
}

func (f *fakeScoringJobRepo) GetByID(
	_ context.Context,
	_ int64,
) (*models.Job, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.job == nil {
		return nil, errors.New("job not found")
	}
	return f.job, nil
}

type fakeScoringRankingStore struct {
	state map[string]string

	getErr   error
	applyErr error
	markErr  error

	update      *redisstore.ScoreUpdate
	applyResult *redisstore.ScoreApplyResult
	markCalls   int
}

func (f *fakeScoringRankingStore) GetApplicationHash(
	_ context.Context,
	_ string,
) (map[string]string, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.state, nil
}

func (f *fakeScoringRankingStore) ApplyScoreAtomic(
	_ context.Context,
	update redisstore.ScoreUpdate,
) (*redisstore.ScoreApplyResult, error) {
	if f.applyErr != nil {
		return nil, f.applyErr
	}

	f.update = &update

	if f.applyResult != nil {
		return f.applyResult, nil
	}

	return &redisstore.ScoreApplyResult{Applied: true}, nil
}

func (f *fakeScoringRankingStore) MarkApplicationFailed(
	_ context.Context,
	_ int64,
	_ string,
) (bool, error) {
	f.markCalls++
	if f.markErr != nil {
		return false, f.markErr
	}
	return true, nil
}

func newScoringTestMessage() kafka.ApplicationMessage {
	return kafka.ApplicationMessage{
		ApplicationID: "application-test-1",
		Candidate: kafka.Candidate{
			Name:  "Test Candidate",
			Email: "candidate@example.com",
		},
		CVText:     "Bachelor of Science. Go and PostgreSQL. 5 years experience.",
		JobID:      42,
		ReceivedAt: time.Now().UTC(),
	}
}

func newScoringTestJob() *models.Job {
	return &models.Job{
		JobID:       42,
		Title:       "Go Backend Developer",
		Description: "Backend developer using Go and PostgreSQL",
		Version:     3,
		Requirements: models.JobRequirements{
			RequiredSkills: []models.SkillRequirement{
				{Name: "Go", Weight: 1, MustHave: true},
				{Name: "PostgreSQL", Weight: 1},
			},
			NiceToHaveSkills:   []string{"Docker"},
			MinYearsExperience: 3,
			MinEducation:       models.EducationBachelor,
		},
	}
}

func newScoringTestApplication() *models.Application {
	return &models.Application{
		ApplicationID:    "application-test-1",
		JobID:            42,
		Name:             "Test Candidate",
		Email:            "candidate@example.com",
		CVText:           "Bachelor of Science. Go and PostgreSQL. 5 years experience.",
		ProcessingStatus: models.ProcessingStatusQueued,
		AppliedAt:        time.Now().UTC(),
	}
}

func newScoringTestHandler(
	t *testing.T,
	app *models.Application,
	job *models.Job,
	ranking *fakeScoringRankingStore,
) (*workers.ScoringApplicationHandler, *fakeScoringApplicationRepo) {
	t.Helper()

	appRepo := &fakeScoringApplicationRepo{app: app}

	handler, err := workers.NewScoringApplicationHandler(
		appRepo,
		&fakeScoringJobRepo{job: job},
		ranking,
	)
	if err != nil {
		t.Fatalf("NewScoringApplicationHandler() error = %v", err)
	}

	return handler, appRepo
}

func TestScoringApplicationHandlerScoresAndPersists(t *testing.T) {
	ctx := context.Background()
	message := newScoringTestMessage()

	ranking := &fakeScoringRankingStore{}
	handler, appRepo := newScoringTestHandler(
		t,
		newScoringTestApplication(),
		newScoringTestJob(),
		ranking,
	)

	err := handler.HandleApplication(ctx, message)
	if err != nil {
		t.Fatalf("HandleApplication() error = %v", err)
	}

	if len(appRepo.saved) != 1 {
		t.Fatalf("saved applications = %d, want 1", len(appRepo.saved))
	}

	saved := appRepo.saved[0]

	if saved.ProcessingStatus != models.ProcessingStatusScored {
		t.Errorf("status = %q, want SCORED", saved.ProcessingStatus)
	}

	if saved.Score == nil || *saved.Score <= 0 {
		t.Errorf("expected a positive score, got %v", saved.Score)
	}

	if saved.Breakdown == nil {
		t.Fatal("expected score breakdown to be persisted")
	}

	if saved.ScoredVersion == nil || *saved.ScoredVersion != 3 {
		t.Errorf("scored version = %v, want 3", saved.ScoredVersion)
	}

	if saved.YearsExperience != 5 {
		t.Errorf("years experience = %v, want 5", saved.YearsExperience)
	}

	if saved.Education != models.EducationBachelor {
		t.Errorf("education = %q, want BACHELOR", saved.Education)
	}

	if len(saved.Skills) == 0 {
		t.Error("expected skills to be extracted from CV")
	}

	if ranking.update == nil {
		t.Fatal("expected Redis score update")
	}

	if ranking.update.JobID != 42 {
		t.Errorf("Redis job ID = %d, want 42", ranking.update.JobID)
	}

	if ranking.update.JobVersion != 3 {
		t.Errorf("Redis job version = %d, want 3", ranking.update.JobVersion)
	}
}

func TestScoringApplicationHandlerPreservesExplicitEmptySkills(t *testing.T) {
	message := newScoringTestMessage()

	// Explicit empty skills must not trigger CV skill extraction.
	message.Skills = []string{}

	ranking := &fakeScoringRankingStore{}
	handler, appRepo := newScoringTestHandler(
		t,
		newScoringTestApplication(),
		newScoringTestJob(),
		ranking,
	)

	err := handler.HandleApplication(context.Background(), message)
	if err != nil {
		t.Fatalf("HandleApplication() error = %v", err)
	}

	if len(appRepo.saved) != 1 {
		t.Fatalf("saved applications = %d, want 1", len(appRepo.saved))
	}

	saved := appRepo.saved[0]

	if len(saved.Skills) != 0 {
		t.Errorf("skills = %v, want empty", saved.Skills)
	}

	if !saved.KnockedOut {
		t.Error("candidate should be knocked out because required Go skill was not supplied")
	}
}

func TestScoringApplicationHandlerDoesNotUpdateRedisWhenPostgresFails(t *testing.T) {
	ranking := &fakeScoringRankingStore{}

	handler, appRepo := newScoringTestHandler(
		t,
		newScoringTestApplication(),
		newScoringTestJob(),
		ranking,
	)

	appRepo.saveErr = errors.New("postgres unavailable")

	err := handler.HandleApplication(
		context.Background(),
		newScoringTestMessage(),
	)
	if err == nil {
		t.Fatal("expected persistence error")
	}

	if ranking.update != nil {
		t.Error("Redis must not be updated when PostgreSQL persistence fails")
	}
}

func TestScoringApplicationHandlerReturnsErrorWhenRedisFails(t *testing.T) {
	ranking := &fakeScoringRankingStore{
		applyErr: errors.New("redis unavailable"),
	}

	handler, appRepo := newScoringTestHandler(
		t,
		newScoringTestApplication(),
		newScoringTestJob(),
		ranking,
	)

	err := handler.HandleApplication(
		context.Background(),
		newScoringTestMessage(),
	)
	if err == nil {
		t.Fatal("expected Redis error")
	}

	if len(appRepo.saved) != 1 {
		t.Error("PostgreSQL should be persisted before Redis is updated")
	}
}

func TestScoringApplicationHandlerSkipsAlreadyAppliedScore(t *testing.T) {
	ranking := &fakeScoringRankingStore{
		state: map[string]string{
			"job_id":            "42",
			"processing_status": "SCORED",
			"scored_version":    "3",
		},
	}

	handler, appRepo := newScoringTestHandler(
		t,
		newScoringTestApplication(),
		newScoringTestJob(),
		ranking,
	)

	err := handler.HandleApplication(
		context.Background(),
		newScoringTestMessage(),
	)
	if err != nil {
		t.Fatalf("HandleApplication() error = %v", err)
	}

	if len(appRepo.saved) != 0 {
		t.Error("already applied score must not be persisted again")
	}

	if ranking.update != nil {
		t.Error("already applied score must not be sent to Redis again")
	}
}

func TestScoringApplicationHandlerHandlesFailedApplication(t *testing.T) {
	app := newScoringTestApplication()
	app.ProcessingStatus = models.ProcessingStatusFailed

	ranking := &fakeScoringRankingStore{}
	handler, appRepo := newScoringTestHandler(
		t,
		app,
		newScoringTestJob(),
		ranking,
	)

	err := handler.HandleApplication(
		context.Background(),
		newScoringTestMessage(),
	)
	if err != nil {
		t.Fatalf("HandleApplication() error = %v", err)
	}

	if ranking.markCalls != 1 {
		t.Errorf("Redis failure-mark calls = %d, want 1", ranking.markCalls)
	}

	if len(appRepo.saved) != 0 {
		t.Error("failed application must not be scored")
	}
}
