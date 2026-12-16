package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/webhooks"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var bulkWriter *repositories.BulkWriter
	var closeDatabase func()
	if os.Getenv("DATABASE_URL") != "" {
		startupCtx, cancel := context.WithTimeout(rootCtx, 10*time.Second)
		pool, err := postgresdb.NewPool(startupCtx)
		if err != nil {
			cancel()
			log.Fatalf("initialize PostgreSQL: %v", err)
		}
		if err := postgresdb.CheckReady(startupCtx, pool); err != nil {
			pool.Close()
			cancel()
			log.Fatalf("PostgreSQL readiness check: %v", err)
		}
		cancel()

		appRepo := repositories.NewPostgresApplicationRepository(pool)
		bulkWriter, err = repositories.NewBulkWriter(appRepo, repositories.BulkWriterOptions{BatchSize: 200, FlushInterval: 250 * time.Millisecond, FlushTimeout: 15 * time.Second})

		if err != nil {
			pool.Close()
			log.Fatalf("initialize score bulk writer: %v", err)
		}
		closeDatabase = pool.Close
		log.Printf("PostgreSQL is ready; score bulk writer initialized")
	}

	var closeWebhookRedis func() error
	if webhookURL := os.Getenv("WEBHOOK_URL"); webhookURL != "" {
		store, err := redisstore.New(rootCtx, os.Getenv("REDIS_URL"))
		if err != nil {
			log.Fatalf("webhooks: connect to Redis: %v", err)
		}
		closeWebhookRedis = store.Close
		go webhooks.New(webhookURL).Run(rootCtx, store.Client())
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	server := &http.Server{Addr: ":" + port, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Smart Hiring API listening on :%s", port)
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}
	case <-rootCtx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown: %v", err)
	}
	if bulkWriter != nil {
		if err := bulkWriter.Close(shutdownCtx); err != nil {
			log.Printf("score bulk writer final flush failed; pending scores were not discarded: %v", err)
		}
	}
	if closeDatabase != nil {
		closeDatabase()
	}
	if closeWebhookRedis != nil {
		_ = closeWebhookRedis()
	}
}
