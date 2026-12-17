package tests

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

func TestPostgresJobChangeRepositoryIntegration(t *testing.T) {

	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool, err := postgresdb.NewPool(ctx)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	jobRepo := repositories.NewPostgresJobRepository(pool)
	changeRepo := repositories.NewPostgresJobChangeRepository(pool)
	jobID := time.Now().UnixNano()

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE job_id = $1`, jobID)
	})

	job := &models.Job{
		JobID:       jobID,
		Title:       "Job Change Integration Test",
		Description: "Testing persistent job changes",
	}

	if err := jobRepo.Create(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	supportedTypes := []models.JobChangeType{
		models.ChangeTopChanged,
		models.ChangeDecisionChanged,
		models.ChangeJobUpdated,
		models.ChangeRescoreCompleted,
		models.ChangeJobClosed,
	}

	for i, eventType := range supportedTypes {
		change := &models.JobChange{
			JobID: jobID,
			Seq:   int64(i + 1),
			Type:  eventType,
			Payload: map[string]any{
				"test":  true,
				"event": string(eventType),
			},
			Ts: time.Now().UTC(),
		}

		if err := changeRepo.Append(ctx, change); err != nil {
			t.Errorf("Append %s: %v", eventType, err)
		}
	}

	err = changeRepo.Append(ctx, &models.JobChange{
		JobID:   jobID,
		Seq:     6,
		Type:    models.JobChangeType("APPLICATION_SCORED"),
		Payload: map[string]any{"score": 90},
	})

	if !errors.Is(err, repositories.ErrUnsupportedJobChangeType) {
		t.Errorf("expected ErrUnsupportedJobChangeType, got %v", err)
	}

	err = changeRepo.Append(ctx, &models.JobChange{
		JobID:   jobID + 999999,
		Seq:     1,
		Type:    models.ChangeTopChanged,
		Payload: map[string]any{"top_n": 5},
	})

	if !errors.Is(err, repositories.ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}

	err = changeRepo.Append(ctx, &models.JobChange{
		JobID:   jobID,
		Seq:     1,
		Type:    models.ChangeTopChanged,
		Payload: map[string]any{"top_n": 10},
	})

	if !errors.Is(err, repositories.ErrJobChangeAlreadyExists) {
		t.Errorf("expected ErrJobChangeAlreadyExists, got %v", err)
	}

	expectedTs := time.Now().UTC().Truncate(time.Microsecond)

	expectedPayload := map[string]any{
		"decision": "HIRED",
		"reason":   "test",
	}

	err = changeRepo.Append(ctx, &models.JobChange{
		JobID:   jobID,
		Seq:     7,
		Type:    models.ChangeDecisionChanged,
		Payload: expectedPayload,
		Ts:      expectedTs,
	})

	if err != nil {
		t.Fatalf("Append event for payload verification: %v", err)
	}

	var (
		storedType    string
		storedPayload []byte
		storedTs      time.Time
	)

	err = pool.QueryRow(
		ctx,
		`SELECT type, payload, ts
		 FROM job_changes
		 WHERE job_id = $1 AND seq = 7`,
		jobID,
	).Scan(&storedType, &storedPayload, &storedTs)

	if err != nil {
		t.Fatalf("read persisted job change: %v", err)
	}
	if storedType != string(models.ChangeDecisionChanged) {
		t.Errorf("unexpected stored type: %s", storedType)
	}

	var actualPayload map[string]any

	if err := json.Unmarshal(storedPayload, &actualPayload); err != nil {
		t.Fatalf("decode stored payload: %v", err)
	}

	if !reflect.DeepEqual(expectedPayload, actualPayload) {
		t.Errorf("unexpected payload: expected %v, got %v", expectedPayload, actualPayload)
	}

	if !storedTs.Equal(expectedTs) {
		t.Errorf("unexpected timestamp: expected %s, got %s", expectedTs, storedTs)
	}

	deletedApplications, err := jobRepo.Delete(ctx, jobID)
	if err != nil {
		t.Fatalf("delete job: %v", err)
	}

	if deletedApplications != 0 {
		t.Errorf("expected 0 deleted applications, got %d", deletedApplications)
	}

	var remainingChanges int64

	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_changes WHERE job_id = $1`, jobID).Scan(&remainingChanges)

	if err != nil {
		t.Fatalf("count remaining job changes: %v", err)
	}

	if remainingChanges != 0 {
		t.Errorf("expected 0 remaining job changes after cascade, got %d", remainingChanges)
	}

	_, err = jobRepo.GetByID(ctx, jobID)

	if !errors.Is(err, repositories.ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound after deletion, got %v", err)
	}
}
