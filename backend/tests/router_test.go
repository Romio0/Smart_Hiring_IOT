package tests

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
)

// mockHandler returns a simple HTTP handler that writes its name.
func mockHandler(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, name)
	})
}

// createTestRouteHandlers provides all handlers required by NewRouter.
func createTestRouteHandlers() handlers.RouteHandlers {
	return handlers.RouteHandlers{
		CreateJob:                 mockHandler("CreateJob"),
		ListJobs:                  mockHandler("ListJobs"),
		GetJob:                    mockHandler("GetJob"),
		UpdateJob:                 mockHandler("UpdateJob"),
		CloseJob:                  mockHandler("CloseJob"),
		DeleteJob:                 mockHandler("DeleteJob"),
		CreateApplication:         mockHandler("CreateApplication"),
		UploadApplication:         mockHandler("UploadApplication"),
		BatchApplications:         mockHandler("BatchApplications"),
		GetApplication:            mockHandler("GetApplication"),
		ListApplications:          mockHandler("ListApplications"),
		UpdateApplicationDecision: mockHandler("UpdateApplicationDecision"),
		GetLeaderboard:            mockHandler("GetLeaderboard"),
		GetJobChanges:             mockHandler("GetJobChanges"),
		StreamJobChanges:          mockHandler("StreamJobChanges"),
		GetJobStats:               mockHandler("GetJobStats"),
		RescoreJob:                mockHandler("RescoreJob"),
		Health:                    mockHandler("Health"),
		GlobalStats:               mockHandler("GlobalStats"),
	}
}

// TestRouterRoutes verifies that the main routes are dispatched correctly.
func TestRouterRoutes(t *testing.T) {
	router, err := handlers.NewRouter(createTestRouteHandlers())
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	testCases := []struct {
		name            string
		method          string
		path            string
		expectedHandler string
	}{
		{"Create Job", http.MethodPost, "/api/v1/jobs", "CreateJob"},
		{"List Jobs", http.MethodGet, "/api/v1/jobs", "ListJobs"},
		{"Get Job", http.MethodGet, "/api/v1/jobs/2001", "GetJob"},
		{"Update Job", http.MethodPatch, "/api/v1/jobs/2001", "UpdateJob"},
		{"Close Job", http.MethodPost, "/api/v1/jobs/2001/close", "CloseJob"},
		{"Delete Job", http.MethodDelete, "/api/v1/jobs/2001", "DeleteJob"},
		{"Health", http.MethodGet, "/api/v1/health", "Health"},
		{"Global Stats", http.MethodGet, "/api/v1/stats", "GlobalStats"},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			recorder := httptest.NewRecorder()

			router.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusOK {
				t.Fatalf("expected status %d, got %d", http.StatusOK, recorder.Code)
			}

			if got := recorder.Body.String(); got != tt.expectedHandler {
				t.Errorf("expected handler %q, got %q", tt.expectedHandler, got)
			}
		})
	}
}

// TestRouterMissingHandler verifies that NewRouter rejects missing handlers.
func TestRouterMissingHandler(t *testing.T) {
	testCases := []struct {
		name   string
		remove func(*handlers.RouteHandlers)
	}{
		{"CreateJob", func(h *handlers.RouteHandlers) { h.CreateJob = nil }},
		{"ListJobs", func(h *handlers.RouteHandlers) { h.ListJobs = nil }},
		{"GetJob", func(h *handlers.RouteHandlers) { h.GetJob = nil }},
		{"UpdateJob", func(h *handlers.RouteHandlers) { h.UpdateJob = nil }},
		{"CloseJob", func(h *handlers.RouteHandlers) { h.CloseJob = nil }},
		{"DeleteJob", func(h *handlers.RouteHandlers) { h.DeleteJob = nil }},
		{"CreateApplication", func(h *handlers.RouteHandlers) { h.CreateApplication = nil }},
		{"UploadApplication", func(h *handlers.RouteHandlers) { h.UploadApplication = nil }},
		{"BatchApplications", func(h *handlers.RouteHandlers) { h.BatchApplications = nil }},
		{"GetApplication", func(h *handlers.RouteHandlers) { h.GetApplication = nil }},
		{"ListApplications", func(h *handlers.RouteHandlers) { h.ListApplications = nil }},
		{"UpdateApplicationDecision", func(h *handlers.RouteHandlers) { h.UpdateApplicationDecision = nil }},
		{"GetLeaderboard", func(h *handlers.RouteHandlers) { h.GetLeaderboard = nil }},
		{"GetJobChanges", func(h *handlers.RouteHandlers) { h.GetJobChanges = nil }},
		{"StreamJobChanges", func(h *handlers.RouteHandlers) { h.StreamJobChanges = nil }},
		{"GetJobStats", func(h *handlers.RouteHandlers) { h.GetJobStats = nil }},
		{"RescoreJob", func(h *handlers.RouteHandlers) { h.RescoreJob = nil }},
		{"Health", func(h *handlers.RouteHandlers) { h.Health = nil }},
		{"GlobalStats", func(h *handlers.RouteHandlers) { h.GlobalStats = nil }},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			routeHandlers := createTestRouteHandlers()
			tt.remove(&routeHandlers)

			_, err := handlers.NewRouter(routeHandlers)
			if err == nil {
				t.Fatalf("expected an error when %s handler is missing", tt.name)
			}
		})
	}
}

// TestRouterMethodNotAllowed verifies that unsupported methods return 405.
func TestRouterMethodNotAllowed(t *testing.T) {
	router, err := handlers.NewRouter(createTestRouteHandlers())
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	req := httptest.NewRequest(http.MethodDelete, "/api/v1/jobs", nil)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected status %d, got %d",
			http.StatusMethodNotAllowed, recorder.Code)
	}
}
