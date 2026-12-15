package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
)

func TestWriteError(t *testing.T) {
	recorder := httptest.NewRecorder()

	handlers.WriteError(
		recorder,
		http.StatusNotFound,
		"JOB_NOT_FOUND",
		"job not found",
	)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", recorder.Code)
	}

	if recorder.Header().Get("Content-Type") != "application/json" {
		t.Error("expected application/json content type")
	}

	var response handlers.ErrorResponse

	err := json.Unmarshal(recorder.Body.Bytes(), &response)
	if err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}

	if response.Status != "error" {
		t.Errorf("expected error status, got %s", response.Status)
	}

	if response.Code != "JOB_NOT_FOUND" {
		t.Errorf("unexpected error code: %s", response.Code)
	}

	if response.Message != "job not found" {
		t.Errorf("unexpected message: %s", response.Message)
	}
}

func TestWriteJSON(t *testing.T) {
	recorder := httptest.NewRecorder()

	data := map[string]string{
		"status": "ok",
	}

	handlers.WriteJSON(
		recorder,
		http.StatusCreated,
		data,
	)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", recorder.Code)
	}

	var response map[string]string

	err := json.Unmarshal(recorder.Body.Bytes(), &response)
	if err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}

	if response["status"] != "ok" {
		t.Errorf("expected status ok, got %s", response["status"])
	}
}
