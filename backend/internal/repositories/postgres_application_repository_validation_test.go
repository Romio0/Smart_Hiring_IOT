package repositories

import (
	"context"
	"errors"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func TestCreateReturnsContractValidationCodeBeforeDatabaseAccess(t *testing.T) {
	tests := []struct {
		name string
		app  *models.Application
		code string
	}{
		{
			name: "invalid email",
			app:  &models.Application{Name: "Candidate", Email: "invalid", CVText: "CV", JobID: 1},
			code: "INVALID_EMAIL",
		},
		{
			name: "empty JSON CV",
			app:  &models.Application{Name: "Candidate", Email: "candidate@example.com", CVText: "", JobID: 1},
			code: "INVALID_APPLICATION",
		},
		{
			name: "oversized CV",
			app:  &models.Application{Name: "Candidate", Email: "candidate@example.com", CVText: string(make([]byte, maxCVTextLength+1)), JobID: 1},
			code: "CV_TOO_LARGE",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := NewPostgresApplicationRepository(nil)
			err := repo.Create(context.Background(), tt.app)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("expected ErrInvalidInput, got %v", err)
			}
			var validationErr *ApplicationValidationError
			if !errors.As(err, &validationErr) {
				t.Fatalf("expected ApplicationValidationError, got %T: %v", err, err)
			}
			if validationErr.Code != tt.code {
				t.Fatalf("expected code %q, got %q", tt.code, validationErr.Code)
			}
		})
	}
}

func TestPrepareUnreadableUploadAllowsEmptyExtractedText(t *testing.T) {
	input := &models.Application{
		Name:   "Candidate",
		Email:  "Candidate@Example.com",
		CVText: "",
		JobID:  7,
	}
	prepared, code, err := prepareApplication(input, true)
	if err != nil {
		t.Fatalf("prepare unreadable upload: %v", err)
	}
	if code != "" {
		t.Fatalf("unexpected validation code for unreadable upload: %s", code)
	}
	if prepared.CVText != "" || len(prepared.CVSHA256) != 64 {
		t.Fatalf("expected empty CV text with generated SHA-256, got text=%q hash=%q", prepared.CVText, prepared.CVSHA256)
	}
	if prepared.ApplicationID == "" || prepared.AppliedAt.IsZero() {
		t.Fatalf("expected generated contract fields, got id=%q applied_at=%v", prepared.ApplicationID, prepared.AppliedAt)
	}
}
