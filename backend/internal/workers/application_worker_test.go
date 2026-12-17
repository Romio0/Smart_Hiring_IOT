package workers

import (
	"context"
	"errors"
	"testing"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
)

type fakeApplicationHandler struct{}

func (fakeApplicationHandler) HandleApplication(context.Context, kafka.ApplicationMessage) error {
	return nil
}

type fakeApplicationConsumer struct {
	startFn    func(context.Context) error
	closeCalls int
}

func (f *fakeApplicationConsumer) Start(ctx context.Context) error {
	if f.startFn != nil {
		return f.startFn(ctx)
	}
	return nil
}

func (f *fakeApplicationConsumer) Close() { f.closeCalls++ }

func TestApplicationWorkerStartDelegatesToConsumer(t *testing.T) {
	called := false
	consumer := &fakeApplicationConsumer{
		startFn: func(context.Context) error {
			called = true
			return nil
		},
	}
	worker := newApplicationWorker(consumer)

	if err := worker.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if !called {
		t.Fatal("expected consumer Start to be called")
	}
}

func TestApplicationWorkerStartTreatsCancellationAsGraceful(t *testing.T) {
	consumer := &fakeApplicationConsumer{
		startFn: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	worker := newApplicationWorker(consumer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := worker.Start(ctx); err != nil {
		t.Fatalf("Start() should treat cancellation as graceful, got %v", err)
	}
}

func TestApplicationWorkerStartPropagatesProcessingError(t *testing.T) {
	wantErr := errors.New("processing failed")
	consumer := &fakeApplicationConsumer{startFn: func(context.Context) error { return wantErr }}
	worker := newApplicationWorker(consumer)

	err := worker.Start(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Start() error = %v, want wrapped %v", err, wantErr)
	}
}

func TestApplicationWorkerStartOnlyOnce(t *testing.T) {
	worker := newApplicationWorker(&fakeApplicationConsumer{})
	if err := worker.Start(context.Background()); err != nil {
		t.Fatalf("first Start() error = %v", err)
	}
	if err := worker.Start(context.Background()); !errors.Is(err, ErrWorkerAlreadyStarted) {
		t.Fatalf("second Start() error = %v, want %v", err, ErrWorkerAlreadyStarted)
	}
}

func TestApplicationWorkerCloseIsIdempotent(t *testing.T) {
	consumer := &fakeApplicationConsumer{}
	worker := newApplicationWorker(consumer)

	worker.Close()
	worker.Close()

	if consumer.closeCalls != 1 {
		t.Fatalf("Close() calls = %d, want 1", consumer.closeCalls)
	}
	if err := worker.Start(context.Background()); !errors.Is(err, ErrWorkerClosed) {
		t.Fatalf("Start() after Close() error = %v, want %v", err, ErrWorkerClosed)
	}
}

func TestApplicationWorkerStartRejectsNilContext(t *testing.T) {
	worker := newApplicationWorker(&fakeApplicationConsumer{})
	if err := worker.Start(nil); err == nil {
		t.Fatal("expected error for nil context")
	}
}

func TestNewApplicationWorkerRequiresHandler(t *testing.T) {
	if _, err := NewApplicationWorker([]string{"localhost:9092"}, nil); err == nil {
		t.Fatal("expected error when handler is nil")
	}
}

func TestNewApplicationWorkerRequiresKafkaBrokers(t *testing.T) {
	if _, err := NewApplicationWorker(nil, fakeApplicationHandler{}); err == nil {
		t.Fatal("expected error when brokers are empty")
	}
}
