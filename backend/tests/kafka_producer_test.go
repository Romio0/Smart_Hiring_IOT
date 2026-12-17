package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProducerPublishApplication(t *testing.T) {
	brokers := []string{"localhost:9092"}

	if value := os.Getenv("KAFKA_BROKERS"); value != "" {
		brokers = []string{value}
	}

	applicationID := "integration-test-" +
		strconv.FormatInt(time.Now().UnixNano(), 10)

	message := kafka.ApplicationMessage{
		ApplicationID: applicationID,
		Candidate: kafka.Candidate{
			Name:  "Test Candidate",
			Email: "test@example.com",
		},
		CVText:     "Test CV content",
		JobID:      2001,
		ReceivedAt: time.Now().UTC(),
	}

	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	defer producer.Close()

	publishCtx, cancelPublish := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancelPublish()

	if err := producer.PublishApplication(
		publishCtx,
		message,
	); err != nil {
		t.Fatalf("publish application: %v", err)
	}

	consumerGroup := fmt.Sprintf(
		"producer-test-%d",
		time.Now().UnixNano(),
	)

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(consumerGroup),
		kgo.ConsumeTopics(kafka.ApplicationsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	defer consumer.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer cancel()

	for {
		fetches := consumer.PollFetches(ctx)

		if ctx.Err() != nil {
			t.Fatalf("timed out waiting for message: %v", ctx.Err())
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("consume errors: %v", errs)
		}

		found := false

		fetches.EachRecord(func(record *kgo.Record) {
			if string(record.Key) != applicationID {
				return
			}

			found = true

			received, err := kafka.DecodeApplicationMessage(record.Value)
			if err != nil {
				t.Errorf("decode received message: %v", err)
				return
			}

			if received.ApplicationID != applicationID {
				t.Errorf("unexpected application ID: %s", received.ApplicationID)
			}

			if received.JobID != message.JobID {
				t.Errorf("unexpected job ID: %d", received.JobID)
			}

			if received.Candidate.Email != message.Candidate.Email {
				t.Errorf("unexpected candidate email: %s", received.Candidate.Email)
			}

			expectedJSON, _ := json.Marshal(message)
			actualJSON, _ := json.Marshal(received)

			if string(expectedJSON) != string(actualJSON) {
				t.Errorf("received message does not match published message")
			}
		})

		if found {
			break
		}
	}
}
