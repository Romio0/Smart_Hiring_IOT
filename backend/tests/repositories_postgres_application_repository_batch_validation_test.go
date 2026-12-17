package tests

import (
	"context"
	"errors"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

func TestBatchUpdateScoresRejectsDuplicateIDsAcrossChunksBeforeDatabaseAccess(t *testing.T) {
	score := 80.0
	version := int32(1)
	results := make([]*models.Application, 501)
	for i := range results {
		results[i] = &models.Application{
			ApplicationID: "application-" + string(rune(i+1)),
			JobID:         1,
			Score:         &score,
			ScoredVersion: &version,
		}
	}
	results[500].ApplicationID = results[0].ApplicationID

	repo := repositories.NewPostgresApplicationRepository(nil)
	err := repo.BatchUpdateScores(context.Background(), results)
	if !errors.Is(err, repositories.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for cross-chunk duplicate, got %v", err)
	}
}

func TestBatchUpdateScoresValidatesAllRowsBeforeDatabaseAccess(t *testing.T) {
	score := 80.0
	version := int32(1)
	results := make([]*models.Application, 501)
	for i := range results {
		results[i] = &models.Application{
			ApplicationID: "application-" + string(rune(i+1)),
			JobID:         1,
			Score:         &score,
			ScoredVersion: &version,
		}
	}
	results[500] = nil

	repo := repositories.NewPostgresApplicationRepository(nil)
	err := repo.BatchUpdateScores(context.Background(), results)
	if !errors.Is(err, repositories.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid row in second chunk, got %v", err)
	}
}
