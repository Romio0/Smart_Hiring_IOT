package tests

import (
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/config"
)

// Set a clean environment
func setBaseEnv(t *testing.T) {
	t.Helper()

	t.Setenv("APP_ENV", "")
	t.Setenv("PORT", "")
	t.Setenv("AUTH", "")
	t.Setenv("API_KEY", "")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("REDIS_URL", "")
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "")
}

// Test default values.
func TestLoadDefaults(t *testing.T) {
	setBaseEnv(t)

	cfg, err := config.Load()

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if cfg.Port != 8000 {
		t.Errorf("expected port 8000, got %d", cfg.Port)
	}

	if cfg.AppEnv != "development" {
		t.Errorf("expected development, got %s", cfg.AppEnv)
	}

	if cfg.AuthEnabled {
		t.Error("expected authentication to be disabled")
	}
}

// Test valid custom configuration.
func TestLoadValidConfig(t *testing.T) {
	setBaseEnv(t)

	t.Setenv("APP_ENV", "production")
	t.Setenv("PORT", "9000")
	t.Setenv("AUTH", "1")
	t.Setenv("API_KEY", "test-secret")

	cfg, err := config.Load()

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if cfg.Port != 9000 {
		t.Errorf("expected port 9000, got %d", cfg.Port)
	}

	if !cfg.AuthEnabled {
		t.Error("expected authentication to be enabled")
	}

	if cfg.APIKey != "test-secret" {
		t.Error("API key was not loaded correctly")
	}
}

// Test invalid port values.
func TestLoadInvalidPort(t *testing.T) {
	invalidPorts := []string{"abc", "0", "65536"}

	for _, port := range invalidPorts {
		t.Run(port, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv("PORT", port)

			_, err := config.Load()

			if err == nil {
				t.Errorf("expected error for port %s", port)
			}
		})
	}
}

// Test invalid AUTH value.
func TestLoadInvalidAuth(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AUTH", "true")

	_, err := config.Load()

	if err == nil {
		t.Error("expected error for invalid AUTH value")
	}
}

// Test missing API key when authentication is enabled.
func TestLoadMissingAPIKey(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AUTH", "1")

	_, err := config.Load()

	if err == nil {
		t.Error("expected error when API_KEY is missing")
	}
}
