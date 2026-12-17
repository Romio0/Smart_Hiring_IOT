package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const ApplicationsTopic = "applications"

type Producer struct {
	client *kgo.Client
	topic  string
}

// NewProducer creates a Kafka producer.
func NewProducer(brokers []string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers are required")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.DisableIdempotentWrite(),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	return &Producer{
		client: client,
		topic:  ApplicationsTopic,
	}, nil
}

// PublishApplication validates, encodes, and publishes an application.
func (p *Producer) PublishApplication(
	ctx context.Context,
	message ApplicationMessage,
) error {
	if err := message.Validate(); err != nil {
		return fmt.Errorf("invalid application: %w", err)
	}

	payload, err := EncodeApplicationMessage(message)
	if err != nil {
		return fmt.Errorf("encode application: %w", err)
	}

	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(message.ApplicationID),
		Value: payload,
	}

	results := p.client.ProduceSync(ctx, record)

	if err := results.FirstErr(); err != nil {
		return fmt.Errorf(
			"publish application %s: %w",
			message.ApplicationID,
			err,
		)
	}

	return nil
}

// PublishApplications publishes multiple applications in one Kafka batch.
func (p *Producer) PublishApplications(
	ctx context.Context,
	messages []ApplicationMessage,
) error {
	if p == nil || p.client == nil {
		return errors.New("Kafka producer is not initialized")
	}

	if ctx == nil {
		return errors.New("context is required")
	}

	if len(messages) == 0 {
		return nil
	}

	records := make([]*kgo.Record, 0, len(messages))

	// Validate and encode all messages before publishing.
	for i, message := range messages {
		payload, err := EncodeApplicationMessage(message)
		if err != nil {
			return fmt.Errorf(
				"encode application at batch index %d: %w",
				i,
				err,
			)
		}

		records = append(records, &kgo.Record{
			Topic: p.topic,
			Key:   []byte(message.ApplicationID),
			Value: payload,
		})
	}

	results := p.client.ProduceSync(ctx, records...)

	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("publish application batch: %w", err)
	}

	return nil
}

// Close closes the Kafka producer.
func (p *Producer) Close() {
	p.client.Close()
}
