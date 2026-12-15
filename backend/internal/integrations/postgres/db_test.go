package postgres

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestNewPool(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := NewPool(ctx)
	if err != nil {
		t.Fatalf("Failed to connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	t.Log("Successfully connected to PostgreSQL")
}
