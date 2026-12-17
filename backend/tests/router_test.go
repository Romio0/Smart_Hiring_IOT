package tests

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
)

// mockHandler returns a simple HTTP handler that writes its name.
// This lets us test routing without a database or external services.
func mockHandler(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, name)
	})
}

// createTestRouteHandlers provides all handlers required by NewRouter.
// The twelve integration handlers are left nil intentionally, so the
// router assigns its temporary NOT_IMPLEMENTED handler to those routes.
func createTestRouteHandlers() handlers.RouteHandlers {
	return handlers.RouteHandlers{
		// Routes 1-5: Job Management
		CreateJob: mockHandler("CreateJob"),
		ListJobs:  mockHandler("ListJobs"),
		GetJob:    mockHandler("GetJob"),
		UpdateJob: mockHandler("UpdateJob"),
		CloseJob:  mockHandler("CloseJob"),
		DeleteJob: mockHandler("DeleteJob"),

		// Routes 6-16 are intentionally nil for fallback tests.

		// Routes 18-19: System Monitoring
		Health:      mockHandler("Health"),
		GlobalStats: mockHandler("GlobalStats"),
	}
}

// TestRouterRoutes verifies that the seven implemented foundation routes
// are dispatched to their corresponding handlers.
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
		{
			name:            "Create Job",
			method:          http.MethodPost,
			path:            "/api/v1/jobs",
			expectedHandler: "CreateJob",
		},
		{
			name:            "List Jobs",
			method:          http.MethodGet,
			path:            "/api/v1/jobs",
			expectedHandler: "ListJobs",
		},
		{
			name:            "Get Job",
			method:          http.MethodGet,
			path:            "/api/v1/jobs/2001",
			expectedHandler: "GetJob",
		},
		{
			name:            "Update Job",
			method:          http.MethodPatch,
			path:            "/api/v1/jobs/2001",
			expectedHandler: "UpdateJob",
		},
		{
			name:            "Close Job",
			method:          http.MethodPost,
			path:            "/api/v1/jobs/2001/close",
			expectedHandler: "CloseJob",
		},
		{
			name:            "Delete Job",
			method:          http.MethodDelete,
			path:            "/api/v1/jobs/2001",
			expectedHandler: "DeleteJob",
		},
		{
			name:            "Health",
			method:          http.MethodGet,
			path:            "/api/v1/health",
			expectedHandler: "Health",
		},
		{
			name:            "Global Stats",
			method:          http.MethodGet,
			path:            "/api/v1/stats",
			expectedHandler: "GlobalStats",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			recorder := httptest.NewRecorder()

			router.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusOK {
				t.Fatalf(
					"expected status %d, got %d",
					http.StatusOK,
					recorder.Code,
				)
			}

			if got := recorder.Body.String(); got != tt.expectedHandler {
				t.Errorf(
					"expected handler %q, got %q",
					tt.expectedHandler,
					got,
				)
			}
		})
	}
}

// TestRouterMissingHandler verifies that NewRouter fails when one of
// Member 1's required handlers is missing.
func TestRouterMissingHandler(t *testing.T) {
	routeHandlers := createTestRouteHandlers()
	routeHandlers.CreateJob = nil

	_, err := handlers.NewRouter(routeHandlers)
	if err == nil {
		t.Fatal("expected an error when a required handler is missing")
	}
}

// TestRouterMethodNotAllowed verifies that a known path with an
// unsupported HTTP method returns 405 Method Not Allowed.
func TestRouterMethodNotAllowed(t *testing.T) {
	router, err := handlers.NewRouter(createTestRouteHandlers())
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodDelete,
		"/api/v1/jobs",
		nil,
	)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Errorf(
			"expected status %d, got %d",
			http.StatusMethodNotAllowed,
			recorder.Code,
		)
	}
}

// TestRouterUnimplementedRoutes verifies that all twelve integration
// routes are registered and return the temporary 501 JSON response
// while their real handlers have not yet been supplied.
func TestRouterUnimplementedRoutes(t *testing.T) {
	router, err := handlers.NewRouter(createTestRouteHandlers())
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	testCases := []struct {
		name   string
		method string
		path   string
	}{
		{
			name:   "Create Application",
			method: http.MethodPost,
			path:   "/api/v1/jobs/2001/applications",
		},
		{
			name:   "Upload Application",
			method: http.MethodPost,
			path:   "/api/v1/jobs/2001/applications/upload",
		},
		{
			name:   "Batch Applications",
			method: http.MethodPost,
			path:   "/api/v1/jobs/2001/applications/batch",
		},
		{
			name:   "Get Application",
			method: http.MethodGet,
			path:   "/api/v1/applications/app-123",
		},
		{
			name:   "List Applications",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/applications",
		},
		{
			name:   "Update Application Decision",
			method: http.MethodPatch,
			path:   "/api/v1/applications/app-123/decision",
		},
		{
			name:   "Get Leaderboard",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/leaderboard",
		},
		{
			name:   "Get Job Changes",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/changes",
		},
		{
			name:   "Stream Job Changes",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/stream",
		},
		{
			name:   "Get Job Stats",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/stats",
		},
		{
			name:   "Rescore Job",
			method: http.MethodPost,
			path:   "/api/v1/jobs/2001/rescore",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			recorder := httptest.NewRecorder()

			router.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusNotImplemented {
				t.Fatalf(
					"expected status %d, got %d",
					http.StatusNotImplemented,
					recorder.Code,
				)
			}

			if got := recorder.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf(
					"expected Content-Type application/json, got %q",
					got,
				)
			}

			var response handlers.ErrorResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("invalid JSON response: %v", err)
			}

			if response.Status != "error" {
				t.Errorf(
					"expected response status %q, got %q",
					"error",
					response.Status,
				)
			}

			if response.Code != "NOT_IMPLEMENTED" {
				t.Errorf(
					"expected error code %q, got %q",
					"NOT_IMPLEMENTED",
					response.Code,
				)
			}

			if response.Message != "this endpoint is not implemented yet" {
				t.Errorf(
					"unexpected error message: %q",
					response.Message,
				)
			}
		})
	}
}

// TestRouterProvidedIntegrationHandler verifies that a real integration
// handler takes precedence over the temporary fallback when supplied.
func TestRouterProvidedIntegrationHandler(t *testing.T) {
	routeHandlers := createTestRouteHandlers()
	routeHandlers.GetLeaderboard = mockHandler("GetLeaderboard")

	router, err := handlers.NewRouter(routeHandlers)
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/jobs/2001/leaderboard",
		nil,
	)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}

	if got := recorder.Body.String(); got != "GetLeaderboard" {
		t.Errorf("expected GetLeaderboard handler, got %q", got)
	}
}
