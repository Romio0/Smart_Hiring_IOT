package workers

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
)

type kafkaIntegrationHandler struct {
	expectedApplicationID string
	received              chan kafka.ApplicationMessage
}

func (h *kafkaIntegrationHandler) HandleApplication(
	ctx context.Context,
	message kafka.ApplicationMessage,
) error {
	if message.ApplicationID != h.expectedApplicationID {
		return nil
	}

	select {
	case h.received <- message:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestApplicationWorkerConsumesRealKafkaMessage verifies that the real worker,
// real franz-go consumer, and real Kafka broker work together end to end.
// It uses a unique consumer group so it never changes production offsets.
func TestApplicationWorkerConsumesRealKafkaMessage(t *testing.T) {
	brokers := []string{"localhost:9092"}
	if value := os.Getenv("KAFKA_BROKERS"); value != "" {
		brokers = []string{value}
	}

	applicationID := "worker-integration-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	groupID := fmt.Sprintf("worker-integration-group-%d", time.Now().UnixNano())

	handler := &kafkaIntegrationHandler{
		expectedApplicationID: applicationID,
		received:              make(chan kafka.ApplicationMessage, 1),
	}

	worker, err := newApplicationWorkerWithGroup(brokers, groupID, handler)
	if err != nil {
		t.Fatalf("create application worker: %v", err)
	}
	defer worker.Close()

	ctx, cancel := context.WithCancel(context.Background())
	startResult := make(chan error, 1)
	go func() {
		startResult <- worker.Start(ctx)
	}()

	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		cancel()
		t.Fatalf("create Kafka producer: %v", err)
	}
	defer producer.Close()

	message := kafka.ApplicationMessage{
		ApplicationID: applicationID,
		Candidate: kafka.Candidate{
			Name:  "Worker Integration Candidate",
			Email: applicationID + "@example.com",
		},
		CVText:     "Integration test CV content",
		JobID:      2001,
		ReceivedAt: time.Now().UTC(),
	}

	publishCtx, cancelPublish := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelPublish()
	if err := producer.PublishApplication(publishCtx, message); err != nil {
		cancel()
		t.Fatalf("publish application: %v", err)
	}

	select {
	case received := <-handler.received:
		if received.ApplicationID != message.ApplicationID {
			t.Fatalf("received application ID = %q, want %q", received.ApplicationID, message.ApplicationID)
		}
		if received.JobID != message.JobID {
			t.Fatalf("received job ID = %d, want %d", received.JobID, message.JobID)
		}
		if received.Candidate.Email != message.Candidate.Email {
			t.Fatalf("received candidate email = %q, want %q", received.Candidate.Email, message.Candidate.Email)
		}
	case err := <-startResult:
		cancel()
		t.Fatalf("worker stopped before receiving the message: %v", err)
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatal("timed out waiting for the worker to process the Kafka message")
	}

	cancel()
	select {
	case err := <-startResult:
		if err != nil {
			t.Fatalf("worker should stop gracefully after cancellation, got: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not stop after context cancellation")
	}
}
