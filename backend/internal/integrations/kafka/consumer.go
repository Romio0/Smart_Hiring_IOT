package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"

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

// NewConsumer creates the production Kafka consumer using the scoring-workers group.
func NewConsumer(
	brokers []string,
	handler ApplicationHandler,
) (*Consumer, error) {
	return NewConsumerWithGroup(brokers, ApplicationsConsumerGroup, handler)
}

// NewConsumerWithGroup creates a Kafka consumer with an explicit consumer group.
func NewConsumerWithGroup(
	brokers []string,
	groupID string,
	handler ApplicationHandler,
) (*Consumer, error) {
	return newConsumer(brokers, groupID, handler)
}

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

// Start consumes and processes application messages.
func (c *Consumer) Start(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("kafka consumer is not initialized")
	}
	if ctx == nil {
		return errors.New("context is required")
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		fetches := c.client.PollFetches(ctx)

		if err := ctx.Err(); err != nil {
			return err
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
				log.Printf("skipping bad kafka message at partition %d offset %d: %v", record.Partition, record.Offset, err)
			} else {
				operation := fmt.Sprintf("application %s", message.ApplicationID)
				err = retryUntilSuccess(ctx, "process "+operation, func() error {
					err := c.handler(ctx, message)
					if errors.Is(err, ErrPermanent) {
						log.Printf("skipping %s: %v", operation, err)
						return nil
					}
					return err
				})
				if err != nil {
					processingErr = fmt.Errorf("process %s: %w", operation, err)
					return
				}
			}

			if err := retryUntilSuccess(ctx, "commit record", func() error {
				return c.client.CommitRecords(ctx, record)
			}); err != nil {
				processingErr = fmt.Errorf("commit record: %w", err)
			}
		})

		if processingErr != nil {
			return processingErr
		}
	}
}

// Close closes the Kafka consumer.
func (c *Consumer) Close() {
	if c != nil && c.client != nil {
		c.client.Close()
	}
}
