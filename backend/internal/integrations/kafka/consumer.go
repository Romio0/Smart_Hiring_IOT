package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

const ApplicationsConsumerGroup = "scoring-workers"

// ApplicationHandler processes an application message.
type ApplicationHandler func(
	ctx context.Context,
	message ApplicationMessage,
) error

// Consumer reads application events from Kafka.
type Consumer struct {
	client  *kgo.Client
	handler ApplicationHandler
}

// NewConsumer creates a production Kafka consumer.
func NewConsumer(
	brokers []string,
	handler ApplicationHandler,
) (*Consumer, error) {
	return newConsumer(
		brokers,
		ApplicationsConsumerGroup,
		handler,
	)
}

// newConsumer creates a consumer with a configurable group ID.
func newConsumer(
	brokers []string,
	groupID string,
	handler ApplicationHandler,
) (*Consumer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers are required")
	}

	if groupID == "" {
		return nil, errors.New("consumer group is required")
	}

	if handler == nil {
		return nil, errors.New("application handler is required")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeTopics(ApplicationsTopic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	return &Consumer{
		client:  client,
		handler: handler,
	}, nil
}

// Start consumes application messages until the context is cancelled.
func (c *Consumer) Start(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		fetches := c.client.PollFetches(ctx)

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if fetches.IsClientClosed() {
			return errors.New("kafka consumer is closed")
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			fmt.Printf(
				"Kafka fetch error: topic=%s partition=%d error=%v\n",
				topic,
				partition,
				err,
			)
		})

		var processingErr error

		fetches.EachRecord(func(record *kgo.Record) {
			if processingErr != nil {
				return
			}

			message, err := DecodeApplicationMessage(record.Value)
			if err != nil {
				processingErr = fmt.Errorf(
					"decode application message: %w",
					err,
				)
				return
			}

			if err := c.handler(ctx, message); err != nil {
				processingErr = fmt.Errorf(
					"process application %s: %w",
					message.ApplicationID,
					err,
				)
				return
			}

			if err := c.client.CommitRecords(ctx, record); err != nil {
				processingErr = fmt.Errorf(
					"commit application %s: %w",
					message.ApplicationID,
					err,
				)
			}
		})

		if processingErr != nil {
			return processingErr
		}
	}
}

// Close closes the Kafka consumer.
func (c *Consumer) Close() {
	c.client.Close()
}
