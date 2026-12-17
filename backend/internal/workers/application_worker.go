package workers

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
)

var (
	ErrWorkerAlreadyStarted = errors.New("application worker has already been started")
	ErrWorkerClosed         = errors.New("application worker is closed")
)

// ApplicationHandler performs the application-processing business logic.
// Implementations can adapt the persistence and scoring modules without
// coupling the Kafka package to those modules.
type ApplicationHandler interface {
	HandleApplication(ctx context.Context, message kafka.ApplicationMessage) error
}

type applicationConsumer interface {
	Start(ctx context.Context) error
	Close()
}

// ApplicationWorker owns the Kafka consumer lifecycle and delegates each
// decoded message to the supplied application handler.
type ApplicationWorker struct {
	consumer applicationConsumer

	mu      sync.Mutex
	started bool
	closed  bool
}

// NewApplicationWorker creates the production Kafka consumer and connects it
// to the supplied application handler.
func NewApplicationWorker(
	brokers []string,
	handler ApplicationHandler,
) (*ApplicationWorker, error) {
	return newApplicationWorkerWithGroup(
		brokers,
		kafka.ApplicationsConsumerGroup,
		handler,
	)
}

// newApplicationWorkerWithGroup creates a worker with a specific consumer
// group. Keeping this helper package-private allows integration tests to use
// an isolated group without changing the production group configuration.
func newApplicationWorkerWithGroup(
	brokers []string,
	groupID string,
	handler ApplicationHandler,
) (*ApplicationWorker, error) {
	if handler == nil {
		return nil, errors.New("application handler is required")
	}

	consumer, err := kafka.NewConsumerWithGroup(brokers, groupID, handler.HandleApplication)
	if err != nil {
		return nil, fmt.Errorf("create application worker consumer: %w", err)
	}

	return newApplicationWorker(consumer), nil
}

func newApplicationWorker(consumer applicationConsumer) *ApplicationWorker {
	return &ApplicationWorker{consumer: consumer}
}

// Start runs the consumer until the context is cancelled or processing fails.
// Context cancellation is treated as a graceful shutdown.
func (w *ApplicationWorker) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("worker context is required")
	}
	if w == nil || w.consumer == nil {
		return errors.New("application worker is not initialized")
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrWorkerClosed
	}
	if w.started {
		w.mu.Unlock()
		return ErrWorkerAlreadyStarted
	}
	w.started = true
	w.mu.Unlock()

	err := w.consumer.Start(ctx)
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("run application worker: %w", err)
	}
	return nil
}

// Close releases the underlying Kafka consumer. It is safe to call more than once.
func (w *ApplicationWorker) Close() {
	if w == nil {
		return
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	consumer := w.consumer
	w.mu.Unlock()

	if consumer != nil {
		consumer.Close()
	}
}
