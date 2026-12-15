package postgres

import (
	"context"
	"testing"
	"time"
)

func TestCheckReady(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := NewPool(ctx)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	defer pool.Close()

	if err := CheckReady(ctx, pool); err != nil {
		t.Fatalf("CheckReady() error = %v", err)
	}
}

func TestCheckReadyNilPool(t *testing.T) {
	ctx := context.Background()

	err := CheckReady(ctx, nil)
	if err == nil {
		t.Fatal("expected error for nil pool")
	}
}
