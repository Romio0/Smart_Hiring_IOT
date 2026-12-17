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

	// First attempt: the handler fails for the target message.
	firstAttempt := make(chan struct{}, 1)

	handlerFails := func(
		ctx context.Context,
		msg ApplicationMessage,
	) error {
		if msg.ApplicationID != applicationID {
			return nil
		}

		firstAttempt <- struct{}{}
		return errors.New("simulated processing failure")
	}

	firstConsumer, err := newConsumer(
		brokers,
		groupID,
		handlerFails,
	)
	if err != nil {
		t.Fatalf("create first consumer: %v", err)
	}

	firstCtx, cancelFirst := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)

	firstResult := make(chan error, 1)

	go func() {
		firstResult <- firstConsumer.Start(firstCtx)
	}()

	select {
	case <-firstAttempt:
		// Target message reached the handler.
	case err := <-firstResult:
		t.Fatalf("consumer stopped before processing target: %v", err)
	case <-firstCtx.Done():
		t.Fatal("timeout waiting for first processing attempt")
	}

	select {
	case err := <-firstResult:
		if err == nil {
			t.Fatal("expected processing error, got nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not return after handler failure")
	}

	cancelFirst()
	firstConsumer.Close()

	// Second attempt: the same message should be received again.
	secondAttempt := make(chan struct{}, 1)

	handlerSucceeds := func(
		ctx context.Context,
		msg ApplicationMessage,
	) error {
		if msg.ApplicationID == applicationID {
			secondAttempt <- struct{}{}
		}
		return nil
	}

	secondConsumer, err := newConsumer(
		brokers,
		groupID,
		handlerSucceeds,
	)
	if err != nil {
		t.Fatalf("create second consumer: %v", err)
	}
	defer secondConsumer.Close()

	secondCtx, cancelSecond := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer cancelSecond()

	secondResult := make(chan error, 1)

	go func() {
		secondResult <- secondConsumer.Start(secondCtx)
	}()

	select {
	case <-secondAttempt:
		// The uncommitted message was received again.
	case err := <-secondResult:
		t.Fatalf("second consumer stopped unexpectedly: %v", err)
	case <-secondCtx.Done():
		t.Fatal("message was not received again after processing failure")
	}
}
