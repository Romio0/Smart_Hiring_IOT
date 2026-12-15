package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/config"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
)

// AuthMiddleware checks whether a request has a valid API key.
func AuthMiddleware(cfg config.Config, next http.Handler) http.Handler {

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		// Allow all requests when authentication is disabled.
		if !cfg.AuthEnabled {
			next.ServeHTTP(w, r)
			return
		}

		if isPublic(r) {
			next.ServeHTTP(w, r)
			return
		}

		// Read the API key from the request header.
		providedKey := r.Header.Get("X-API-Key")

		if cfg.APIKey == "" || subtle.ConstantTimeCompare([]byte(providedKey), []byte(cfg.APIKey)) != 1 {

			handlers.WriteError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing or invalid API key")
			return
		}

		next.ServeHTTP(w, r)
	})
}

// isPublic Route identifies Routes 6, 7, and 8.
func isPublic(r *http.Request) bool {

	if r.Method != http.MethodPost {
		return false
	}

	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")

	if len(parts) != 5 && len(parts) != 6 {
		return false
	}

	if parts[0] != "api" ||
		parts[1] != "v1" ||
		parts[2] != "jobs" ||
		parts[3] == "" ||
		parts[4] != "applications" {
		return false
	}

	if len(parts) == 5 {
		return true
	}

	return parts[5] == "upload" || parts[5] == "batch"
}
