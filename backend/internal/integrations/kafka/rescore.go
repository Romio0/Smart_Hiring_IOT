package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	RescoreTopic         = "rescore"
	RescoreConsumerGroup = "rescore-coordinator"
)

// RescoreMessage requests a full rescore of all applications for a job version.
type RescoreMessage struct {
	JobID   int64 `json:"job_id"`
	Version int32 `json:"version"`
}

func (m RescoreMessage) Validate() error {
	if m.JobID <= 0 {
		return errors.New("job_id must be positive")
	}
	if m.Version <= 0 {
		return errors.New("version must be positive")
	}
	return nil
}

func EncodeRescoreMessage(m RescoreMessage) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("invalid rescore message: %w", err)
	}

	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode rescore message: %w", err)
	}

	return data, nil
}

func DecodeRescoreMessage(data []byte) (RescoreMessage, error) {
	var message RescoreMessage

	if err := json.Unmarshal(data, &message); err != nil {
		return message, fmt.Errorf("decode rescore message: %w", err)
	}

	if err := message.Validate(); err != nil {
		return message, fmt.Errorf("invalid rescore message: %w", err)
	}

	return message, nil
}

// PublishRescore publishes a rescore request keyed by job_id.
func (p *Producer) PublishRescore(
	ctx context.Context,
	message RescoreMessage,
) error {
	if p == nil || p.client == nil {
		return errors.New("Kafka producer is not initialized")
	}
	if ctx == nil {
		return errors.New("context is required")
	}

	payload, err := EncodeRescoreMessage(message)
	if err != nil {
		return err
	}

	record := &kgo.Record{
		Topic: RescoreTopic,
		Key:   []byte(strconv.FormatInt(message.JobID, 10)),
		Value: payload,
	}

	results := p.client.ProduceSync(ctx, record)

	if err := results.FirstErr(); err != nil {
		return fmt.Errorf(
			"publish rescore request for job %d version %d: %w",
			message.JobID,
			message.Version,
			err,
		)
	}

	return nil
}

// RescoreHandler processes a full-job rescore request.
type RescoreHandler func(
	ctx context.Context,
	message RescoreMessage,
) error

type RescoreConsumer struct {
	client  *kgo.Client
	handler RescoreHandler
}

func NewRescoreConsumer(
	brokers []string,
	handler RescoreHandler,
) (*RescoreConsumer, error) {
	return NewRescoreConsumerWithGroup(
		brokers,
		RescoreConsumerGroup,
		handler,
	)
}

func NewRescoreConsumerWithGroup(
	brokers []string,
	groupID string,
	handler RescoreHandler,
) (*RescoreConsumer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("Kafka brokers are required")
	}
	if strings.TrimSpace(groupID) == "" {
		return nil, errors.New("rescore consumer group is required")
	}
	if handler == nil {
		return nil, errors.New("rescore handler is required")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeTopics(RescoreTopic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create rescore consumer: %w", err)
	}

	return &RescoreConsumer{
		client:  client,
		handler: handler,
	}, nil
}

func (c *RescoreConsumer) Start(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("rescore consumer is not initialized")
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
			return errors.New("rescore consumer is closed")
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			fmt.Printf(
				"Kafka rescore fetch error: topic=%s partition=%d error=%v\n",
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

			message, err := DecodeRescoreMessage(record.Value)
			if err != nil {
				processingErr = fmt.Errorf(
					"decode rescore message: %w",
					err,
				)
				return
			}

			operation := fmt.Sprintf(
				"rescore job %d version %d",
				message.JobID,
				message.Version,
			)

			// Process once. Leave the record uncommitted on failure.
			if err := c.handler(ctx, message); err != nil {
				processingErr = fmt.Errorf(
					"process %s: %w",
					operation,
					err,
				)
				return
			}

			// Commit only after successful processing.
			if err := retryUntilSuccess(ctx, "commit "+operation, func() error {
				return c.client.CommitRecords(ctx, record)
			}); err != nil {
				processingErr = fmt.Errorf(
					"commit %s: %w",
					operation,
					err,
				)
			}
		})

		if processingErr != nil {
			return processingErr
		}
	}
}

func (c *RescoreConsumer) Close() {
	if c != nil && c.client != nil {
		c.client.Close()
	}
}
