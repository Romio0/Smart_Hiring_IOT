package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/api"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/ranking"
	"github.com/redis/go-redis/v9"
	_ "github.com/lib/pq"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}

	// Database connection
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://smart_hiring:smart_hiring_dev@localhost:5432/smart_hiring?sslmode=disable"
	}

	db, err := sql.Open("postgres", dbURL)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("Database ping failed: %v", err)
	}
	log.Println("Database connected successfully")

	// Redis connection
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr: redisURL,
	})

	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		log.Fatalf("Redis connection failed: %v", err)
	}
	log.Println("Redis connected successfully")

	// Kafka producer
	var kafkaProd *kafka.Producer
	kafkaProd, err = kafka.NewProducer()
	if err != nil {
		log.Printf("Warning: Failed to create Kafka producer: %v", err)
	} else {
		defer kafkaProd.Close()
		log.Println("Kafka producer initialized")
	}

	// Ranking service (Redis-backed)
	rankingSvc := ranking.NewRankingService(redisClient)

	// Initialize handlers
	handler := api.NewHandler(db, kafkaProd, rankingSvc)

	mux := http.NewServeMux()

	// Route 18: Health check
	mux.HandleFunc("GET /api/v1/health", handler.HealthCheck)

	// Route 1: Create Job
	mux.HandleFunc("POST /api/v1/jobs", handler.CreateJob)

	// Route 2: List Jobs
	mux.HandleFunc("GET /api/v1/jobs", handler.ListJobs)

	// Job-specific routes
	mux.HandleFunc("GET /api/v1/jobs/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")

		// Check for specific suffixes
		if strings.HasSuffix(path, "/leaderboard") && r.Method == http.MethodGet {
			handler.GetLeaderboard(w, r)
			return
		}
		if strings.HasSuffix(path, "/changes") && r.Method == http.MethodGet {
			handler.GetChanges(w, r)
			return
		}
		if strings.HasSuffix(path, "/stats") && r.Method == http.MethodGet {
			handler.GetJobStats(w, r)
			return
		}
		if strings.HasSuffix(path, "/rescore") && r.Method == http.MethodPost {
			handler.ForceRescore(w, r)
			return
		}
		if strings.HasSuffix(path, "/close") && r.Method == http.MethodPost {
			handler.CloseJob(w, r)
			return
		}
		if strings.HasSuffix(path, "/stream") && r.Method == http.MethodGet {
			handler.StreamChanges(w, r)
			return
		}
		if strings.HasSuffix(path, "/applications") {
			if r.Method == http.MethodPost {
				// Check if it's upload or batch
				if strings.Contains(r.Header.Get("Content-Type"), "multipart/form-data") {
					handler.ApplyUpload(w, r)
					return
				}
				// Check if batch
				contentType := r.Header.Get("Content-Type")
				if strings.Contains(contentType, "application/json") {
					// Need to read body to check if it's batch or single
					handler.Apply(w, r) // For now, handle both with same endpoint
					return
				}
			} else if r.Method == http.MethodGet {
				handler.SearchApplications(w, r)
				return
			}
		}
		if strings.HasSuffix(path, "/applications/upload") && r.Method == http.MethodPost {
			handler.ApplyUpload(w, r)
			return
		}
		if strings.HasSuffix(path, "/applications/batch") && r.Method == http.MethodPost {
			handler.ApplyBatch(w, r)
			return
		}

		// Get job by ID (Route 3)
		if r.Method == http.MethodGet && !strings.Contains(path, "/") {
			handler.GetJob(w, r)
			return
		}

		// Update job (Route 4)
		if r.Method == http.MethodPatch && !strings.Contains(path, "/") {
			handler.UpdateJob(w, r)
			return
		}

		http.NotFound(w, r)
	})

	// Route 17: Delete job
	mux.HandleFunc("DELETE /api/v1/jobs/", handler.DeleteJob)

	// Route 9: Get Application
	mux.HandleFunc("GET /api/v1/applications/", handler.GetApplication)

	// Route 11: Set Decision
	mux.HandleFunc("PATCH /api/v1/applications/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/applications/")
		if strings.HasSuffix(path, "/decision") && r.Method == http.MethodPatch {
			handler.SetDecision(w, r)
			return
		}
		http.NotFound(w, r)
	})

	// Route 19: Global stats
	mux.HandleFunc("GET /api/v1/stats", handler.GetGlobalStats)

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)

	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	go func() {
		log.Printf("Smart Hiring API listening on :%s", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	<-sigChan
	log.Println("Shutting down gracefully...")
	server.Shutdown(context.Background())
}