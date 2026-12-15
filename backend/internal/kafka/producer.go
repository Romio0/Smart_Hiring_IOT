package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/IBM/sarama"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type Producer struct {
	syncProducer sarama.SyncProducer
	topic        string
}

func NewProducer() (*Producer, error) {
	brokers := []string{"localhost:9092"}
	if envBrokers := os.Getenv("KAFKA_BOOTSTRAP_SERVERS"); envBrokers != "" {
		brokers = []string{envBrokers}
	}

	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForLocal       // Only wait for the leader to ack
	config.Producer.Compression = sarama.CompressionLZ4       // Required by contract
	config.Producer.Flush.Frequency = 5                       // Linger.ms=5
	config.Producer.Return.Successes = true

	syncProducer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer: %w", err)
	}

	return &Producer{
		syncProducer: syncProducer,
		topic:        "applications",
	}, nil
}

func (p *Producer) PublishApplication(ctx context.Context, jobID int64, app *models.Application) error {
	// Value is the Application JSON + job_id + received_at
	type Message struct {
		*models.Application
		JobID      int64  `json:"job_id"`
		ReceivedAt string `json:"received_at"`
	}

	msg := Message{
		Application: app,
		JobID:       jobID,
		ReceivedAt:  app.AppliedAt.Format("2006-01-02T15:04:05Z"),
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal application: %w", err)
	}

	// Kafka partition key is application_id
	kafkaMsg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(app.ApplicationID),
		Value: sarama.ByteEncoder(payload),
	}

	partition, offset, err := p.syncProducer.SendMessage(kafkaMsg)
	if err != nil {
		return fmt.Errorf("failed to send message to kafka: %w", err)
	}

	log.Printf("Application %s published to partition %d at offset %d", app.ApplicationID, partition, offset)
	return nil
}

func (p *Producer) Close() error {
	return p.syncProducer.Close()
}
