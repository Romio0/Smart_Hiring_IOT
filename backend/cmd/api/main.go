package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/config"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/handlers"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/middleware"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/webhooks"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/workers"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load configuration: %v", err)
	}

	rootCtx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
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

	bulkWriter, err := repositories.NewBulkWriter(
		appRepo,
		repositories.BulkWriterOptions{
			BatchSize:     200,
			FlushInterval: 250 * time.Millisecond,
			FlushTimeout:  15 * time.Second,
		},
	)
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
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           withCORS(securedRouter),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Initialize scoring handler.
	scoringHandler, err := workers.NewScoringApplicationHandler(
		appRepo,
		jobRepo,
		store,
	)
	if err != nil {
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize scoring application handler: %v", err)
	}

	// Parse Kafka bootstrap servers.
	var brokers []string

	for _, broker := range strings.Split(cfg.KafkaBootstrapServers, ",") {
		broker = strings.TrimSpace(broker)
		if broker != "" {
			brokers = append(brokers, broker)
		}
	}

	if len(brokers) == 0 {
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatal("KAFKA_BOOTSTRAP_SERVERS is required")
	}

	// Initialize Kafka application producer.
	applicationProducer, err := kafka.NewProducer(brokers)
	if err != nil {
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize Kafka application producer: %v", err)
	}

	log.Println("Kafka application producer initialized")

	// Connect job updates to the rescore topic.
	jobHandlers.SetRescorePublisher(applicationProducer)
	applicationHandlers.SetPublisher(applicationProducer)
	applicationHandlers.SetStore(store)
	applicationHandlers.SetJobSyncer(jobHandlers.EnsureJobCached)

	// Initialize application worker.
	applicationWorker, err := workers.NewApplicationWorker(
		brokers,
		scoringHandler,
	)
	if err != nil {
		applicationProducer.Close()
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize application worker: %v", err)
	}

	// Initialize rescore coordinator.
	rescoreCoordinator, err := workers.NewRescoreCoordinator(
		appRepo,
		jobRepo,
		applicationProducer,
		store,
	)
	if err != nil {
		applicationWorker.Close()
		applicationProducer.Close()
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize rescore coordinator: %v", err)
	}

	// Initialize rescore consumer.
	rescoreConsumer, err := kafka.NewRescoreConsumer(
		brokers,
		rescoreCoordinator.HandleRescore,
	)
	if err != nil {
		applicationWorker.Close()
		applicationProducer.Close()
		_ = bulkWriter.Close(context.Background())
		_ = store.Close()
		pool.Close()
		log.Fatalf("initialize rescore consumer: %v", err)
	}

	log.Println("Rescore coordinator initialized")

	if webhookURL := os.Getenv("WEBHOOK_URL"); webhookURL != "" {
		go webhooks.Start(rootCtx, store.Client(), webhookURL)
	}

	serverErr := make(chan error, 1)
	workerErr := make(chan error, 1)
	rescoreErr := make(chan error, 1)

	workerDone := make(chan struct{})
	rescoreDone := make(chan struct{})

	// Start application worker.
	go func() {
		defer close(workerDone)

		err := applicationWorker.Start(rootCtx)

		if err != nil && rootCtx.Err() == nil {
			workerErr <- err
			return
		}

		if rootCtx.Err() == nil {
			workerErr <- errors.New("application worker stopped unexpectedly")
		}
	}()

	// Start rescore consumer.
	go func() {
		defer close(rescoreDone)

		err := rescoreConsumer.Start(rootCtx)

		if err != nil && rootCtx.Err() == nil {
			rescoreErr <- err
			return
		}

		if rootCtx.Err() == nil {
			rescoreErr <- errors.New("rescore consumer stopped unexpectedly")
		}
	}()

	// Start HTTP server.
	go func() {
		log.Printf("Smart Hiring API listening on :%d", cfg.Port)
		serverErr <- server.ListenAndServe()
	}()

	// Wait for shutdown signal or component failure.
	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}

	case err := <-workerErr:
		log.Printf("Application worker error: %v", err)

	case err := <-rescoreErr:
		log.Printf("Rescore coordinator error: %v", err)

	case <-rootCtx.Done():
		log.Println("Shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer cancel()

	// Stop accepting HTTP requests.
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown: %v", err)
	}

	// Stop background consumers.
	stop()

	applicationWorker.Close()
	rescoreConsumer.Close()

	select {
	case <-workerDone:
		log.Println("Application worker stopped")
	case <-shutdownCtx.Done():
		log.Println("Timed out waiting for application worker shutdown")
	}

	select {
	case <-rescoreDone:
		log.Println("Rescore consumer stopped")
	case <-shutdownCtx.Done():
		log.Println("Timed out waiting for rescore consumer shutdown")
	}

	// Close producer after consumers stop.
	applicationProducer.Close()
	log.Println("Kafka application producer closed")

	if err := bulkWriter.Close(shutdownCtx); err != nil {
		log.Printf("score bulk writer final flush failed: %v", err)
	}

	_ = store.Close()
	pool.Close()
	log.Println("Smart Hiring API shutdown complete")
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
