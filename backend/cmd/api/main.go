package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/config"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/middleware"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load configuration: %v", err)
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	startupCtx, startupCancel := context.WithTimeout(rootCtx, 10*time.Second)
	pool, err := postgres.NewPool(startupCtx)
	if err != nil {
		startupCancel()
		log.Fatalf("initialize PostgreSQL: %v", err)
	}
	if err := postgres.CheckReady(startupCtx, pool); err != nil {
		startupCancel()
		pool.Close()
		log.Fatalf("PostgreSQL readiness check: %v", err)
	}

	store, err := redisstore.New(startupCtx, cfg.RedisURL)
	startupCancel()
	if err != nil {
		pool.Close()
		log.Fatalf("initialize Redis: %v", err)
	}

	appRepo := repositories.NewPostgresApplicationRepository(pool)
	bulkWriter, err := repositories.NewBulkWriter(appRepo, repositories.BulkWriterOptions{BatchSize: 200, FlushInterval: 250 * time.Millisecond, FlushTimeout: 15 * time.Second})
	if err != nil {
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize score bulk writer: %v", err)
	}

	jobRepo := repositories.NewPostgresJobRepository(pool)
	jobHandlers := handlers.NewJobHandlers(jobRepo, store)
	startedAt := time.Now().UTC()
	routeHandlers := handlers.RouteHandlers{
		Health:      handlers.NewHealthHandler(pool, store),
		GlobalStats: handlers.NewGlobalStatsHandler(pool, startedAt),
	}
	jobHandlers.RegisterInto(&routeHandlers)
	rankingHandlers := handlers.NewRankingHandlers(store)
	rankingHandlers.RegisterInto(&routeHandlers)
	applicationHandlers := handlers.NewApplicationHandlers(appRepo)
	applicationHandlers.RegisterInto(&routeHandlers)
	router, err := handlers.NewRouter(routeHandlers)
	if err != nil {
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("create HTTP router: %v", err)
	}
	securedRouter := middleware.AuthMiddleware(cfg, router)

	server := &http.Server{Addr: fmt.Sprintf(":%d", cfg.Port), Handler: withCORS(securedRouter), ReadHeaderTimeout: 5 * time.Second}
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Smart Hiring API listening on :%d", cfg.Port)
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
	if err := bulkWriter.Close(shutdownCtx); err != nil {
		log.Printf("score bulk writer final flush failed: %v", err)
	}
	_ = store.Close()
	pool.Close()
}
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
