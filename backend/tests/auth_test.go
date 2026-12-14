package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/config"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/middleware"
)

func loadTestConfig(t *testing.T, authEnabled bool) config.Config {
	t.Helper()

	if authEnabled {
		t.Setenv("AUTH", "1")
		t.Setenv("API_KEY", "test-only-key")
	} else {
		t.Setenv("AUTH", "0")
		t.Setenv("API_KEY", "")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("failed to load test config: %v", err)
	}

	return cfg
}

func testNextHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
}

func TestAuthDisabled(t *testing.T) {
	cfg := loadTestConfig(t, false)

	handler := middleware.AuthMiddleware(cfg, testNextHandler())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/jobs",
		nil,
	)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", recorder.Code)
	}
}

func TestAuthValidKey(t *testing.T) {
	cfg := loadTestConfig(t, true)

	handler := middleware.AuthMiddleware(cfg, testNextHandler())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/jobs",
		nil,
	)

	req.Header.Set("X-API-Key", "test-only-key")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", recorder.Code)
	}
}

func TestAuthInvalidOrMissingKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{
			name: "Missing API Key",
			key:  "",
		},
		{
			name: "Invalid API Key",
			key:  "wrong-test-key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := loadTestConfig(t, true)

			handler := middleware.AuthMiddleware(
				cfg,
				testNextHandler(),
			)

			req := httptest.NewRequest(
				http.MethodGet,
				"/api/v1/jobs",
				nil,
			)

			if tt.key != "" {
				req.Header.Set("X-API-Key", tt.key)
			}

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf(
					"expected 401, got %d",
					recorder.Code,
				)
			}

			var response handlers.ErrorResponse

			if err := json.Unmarshal(
				recorder.Body.Bytes(),
				&response,
			); err != nil {
				t.Fatalf("invalid JSON response: %v", err)
			}

			if response.Code != "UNAUTHORIZED" {
				t.Errorf(
					"expected UNAUTHORIZED, got %s",
					response.Code,
				)
			}
		})
	}
}

func TestAuthPublicApplicationRoutes(t *testing.T) {
	cfg := loadTestConfig(t, true)

	handler := middleware.AuthMiddleware(cfg, testNextHandler())

	tests := []struct {
		name string
		path string
	}{
		{
			name: "JSON Application",
			path: "/api/v1/jobs/2001/applications",
		},
		{
			name: "CV Upload",
			path: "/api/v1/jobs/2001/applications/upload",
		},
		{
			name: "Batch Applications",
			path: "/api/v1/jobs/2001/applications/batch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodPost,
				tt.path,
				nil,
			)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusNoContent {
				t.Errorf(
					"expected 204, got %d",
					recorder.Code,
				)
			}
		})
	}
}

func TestAuthSimilarRoutesAreNotPublic(t *testing.T) {
	cfg := loadTestConfig(t, true)

	handler := middleware.AuthMiddleware(cfg, testNextHandler())

	tests := []struct {
		name   string
		method string
		path   string
	}{
		{
			name:   "List Applications",
			method: http.MethodGet,
			path:   "/api/v1/jobs/2001/applications",
		},
		{
			name:   "Unknown Application Subroute",
			method: http.MethodPost,
			path:   "/api/v1/jobs/2001/applications/unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				tt.method,
				tt.path,
				nil,
			)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusUnauthorized {
				t.Errorf(
					"expected 401, got %d",
					recorder.Code,
				)
			}
		})
	}
}

func TestAuthEmptyConfiguredKey(t *testing.T) {
	cfg := config.Config{
		AuthEnabled: true,
		APIKey:      "",
	}

	handler := middleware.AuthMiddleware(cfg, testNextHandler())

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/v1/jobs",
		nil,
	)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", recorder.Code)
	}
}
