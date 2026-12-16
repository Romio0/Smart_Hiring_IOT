package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv                string
	Port                  int
	AuthEnabled           bool
	APIKey                string
	DatabaseURL           string
	RedisURL              string
	KafkaBootstrapServers string
}

// Load reads and validates application configuration.
func Load() (Config, error) {
	if err := godotenv.Load(); err != nil {
		_ = godotenv.Load("../.env")
	}
	cfg := Config{
		AppEnv:                getEnv("APP_ENV", "development"),
		DatabaseURL:           os.Getenv("DATABASE_URL"),
		RedisURL:              os.Getenv("REDIS_URL"),
		KafkaBootstrapServers: os.Getenv("KAFKA_BOOTSTRAP_SERVERS"),
		APIKey:                os.Getenv("API_KEY"),
	}

	portStr := getEnv("PORT", "8000")

	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("invalid PORT: %q", portStr)
	}

	cfg.Port = port

	auth := getEnv("AUTH", "0")

	switch auth {
	case "0":
		cfg.AuthEnabled = false
	case "1":
		cfg.AuthEnabled = true
	default:
		return Config{}, fmt.Errorf("invalid AUTH value: must be 0 or 1")
	}

	if cfg.AuthEnabled && strings.TrimSpace(cfg.APIKey) == "" {
		return Config{}, fmt.Errorf("API_KEY is required when AUTH=1")
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))

	if value == "" {
		return fallback
	}

	return value
}
