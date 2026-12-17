package scoring

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repository"
	"github.com/redis/go-redis/v9"
)

// Worker consumes application messages from Kafka and processes scoring
type Worker struct {
	kafkaConsumer sarama.Consumer
	redisClient   *redis.Client
	jobRepo       *repository.JobRepository
	appRepo       *repository.ApplicationRepository
}

// NewWorker initializes the scoring worker
func NewWorker(consumer sarama.Consumer, redis *redis.Client, jobRepo *repository.JobRepository, appRepo *repository.ApplicationRepository) *Worker {
	return &Worker{
		kafkaConsumer: consumer,
		redisClient:   redis,
		jobRepo:       jobRepo,
		appRepo:       appRepo,
	}
}

// Start begins listening to the Kafka 'applications' topic
func (w *Worker) Start(ctx context.Context) error {
	partitionList, err := w.kafkaConsumer.Partitions("applications")
	if err != nil {
		return fmt.Errorf("failed to get topic partitions: %w", err)
	}

	for _, partition := range partitionList {
		go func(partition int32) {
			pc, err := w.kafkaConsumer.ConsumePartition("applications", partition, sarama.OffsetNewest)
			if err != nil {
				log.Printf("Failed to consume partition %d: %v", partition, err)
				return
			}
			defer pc.AsyncClose()

			log.Printf("Scoring worker started on partition %d", partition)

			for msg := range pc.Messages() {
				var rawMsg struct {
					ApplicationID string `json:"application_id"`
					JobID         int64  `json:"job_id"`
					Candidate     struct {
						Name     string   `json:"name"`
						Email    string   `json:"email"`
						Phone    string   `json:"phone,omitempty"`
						Location string   `json:"location,omitempty"`
						Skills   []string `json:"skills,omitempty"`
					} `json:"candidate"`
					CVText          string  `json:"cv_text"`
					YearsExperience float64 `json:"years_experience,omitempty"`
					Education       string  `json:"education,omitempty"`
					AppliedAt       string  `json:"applied_at"`
				}

				if err := json.Unmarshal(msg.Value, &rawMsg); err != nil {
					log.Printf("Failed to unmarshal application message: %v", err)
					continue
				}

				// Retrieve the job to get requirements and weights
				job, err := w.jobRepo.GetByID(ctx, rawMsg.JobID)
				if err != nil {
					log.Printf("Failed to retrieve job %d: %v", rawMsg.JobID, err)
					continue
				}

				// Calculate score
				result := CalculateApplicationScore(job, &models.Application{
					ApplicationID:    rawMsg.ApplicationID,
					JobID:            rawMsg.JobID,
					CandidateName:    rawMsg.Candidate.Name,
					Email:            rawMsg.Candidate.Email,
					Phone:            rawMsg.Candidate.Phone,
					Location:         rawMsg.Candidate.Location,
					Skills:           rawMsg.Candidate.Skills,
					YearsExperience:  int(rawMsg.YearsExperience),
					Education:        rawMsg.Education,
					ProcessingStatus: "SCORED",
					AppliedAt:        time.Now(),
				}, 0.5) // Placeholder text similarity

				// Update application score in database
				if err := w.appRepo.UpdateScore(ctx, rawMsg.ApplicationID, result.Score, &result.Breakdown, result.MatchedSkills, result.MissingSkills, job.Version); err != nil {
					log.Printf("Failed to update application score: %v", err)
				}

				// Update Redis ranking (skip if knocked out)
				if !result.KnockedOut {
					err := w.redisClient.ZAdd(ctx, fmt.Sprintf("hiring:ranking:%d", rawMsg.JobID), redis.Z{
						Score:  result.Score,
						Member: rawMsg.ApplicationID,
					}).Err()
					if err != nil {
						log.Printf("Failed to update Redis ranking: %v", err)
					}
				}

				log.Printf("Application %s scored: %.2f (KnockedOut: %v)", rawMsg.ApplicationID, result.Score, result.KnockedOut)
			}
		}(partition)
	}

	return nil
}
