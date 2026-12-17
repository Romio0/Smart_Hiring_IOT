package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestConsumerProcessesAndRetriesApplication(t *testing.T) {
	brokers := []string{"localhost:9092"}

	if value := os.Getenv("KAFKA_BROKERS"); value != "" {
		brokers = []string{value}
	}

	applicationID := "consumer-test-" +
		strconv.FormatInt(time.Now().UnixNano(), 10)

	message := ApplicationMessage{
		ApplicationID: applicationID,
		Candidate: Candidate{
			Name:  "Consumer Test Candidate",
			Email: "consumer-test@example.com",
		},
		CVText:     "Consumer test CV",
		JobID:      2001,
		ReceivedAt: time.Now().UTC(),
	}

	producer, err := NewProducer(brokers)
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	defer producer.Close()

	publishCtx, cancelPublish := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancelPublish()

	if err := producer.PublishApplication(publishCtx, message); err != nil {
		t.Fatalf("publish application: %v", err)
	}

	groupID := fmt.Sprintf(
		"consumer-test-%d",
		time.Now().UnixNano(),
	)

	attempts := make(chan int, 4)
	calls := 0

	handler := func(
		ctx context.Context,
		msg ApplicationMessage,
	) error {
		if msg.ApplicationID != applicationID {
			return nil
		}

		calls++
		attempts <- calls
		if calls == 1 {
			return errors.New("simulated processing failure")
		}
		return nil
	}

	consumer, err := newConsumer(
		brokers,
		groupID,
		handler,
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

	result := make(chan error, 1)

	go func() {
		result <- consumer.Start(ctx)
	}()

	for want := 1; want <= 2; want++ {
		select {
		case got := <-attempts:
			if got != want {
				t.Fatalf("attempt = %d, want %d", got, want)
			}
		case err := <-result:
			t.Fatalf("consumer stopped instead of retrying: %v", err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for attempt %d", want)
		}
	}
}
