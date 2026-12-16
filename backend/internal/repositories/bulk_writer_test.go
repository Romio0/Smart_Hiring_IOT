package repositories

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type fakeScoreBatchRepository struct {
	mu     sync.Mutex
	calls  [][]*models.Application
	err    error
	called chan struct{}
}

func (f *fakeScoreBatchRepository) BatchUpdateScores(_ context.Context, apps []*models.Application) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	batch := make([]*models.Application, len(apps))
	copy(batch, apps)
	f.calls = append(f.calls, batch)
	if f.called != nil {
		select {
		case f.called <- struct{}{}:
		default:
		}
	}
	return f.err
}

func (f *fakeScoreBatchRepository) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func testScoredApplication(id string, version int32) *models.Application {
	return &models.Application{
		ApplicationID: id,
		JobID:         1,
		Score:         floatPointer(80),
		ScoredVersion: &version,
	}
}

func floatPointer(v float64) *float64 { return &v }

func TestBulkWriterAddAndFlushAtBatchSize(t *testing.T) {
	repo := &fakeScoreBatchRepository{called: make(chan struct{}, 1)}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{BatchSize: 2, FlushInterval: time.Hour, FlushTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())

	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(context.Background(), testScoredApplication("a2", 1)); err != nil {
		t.Fatal(err)
	}

	select {
	case <-repo.called:
	case <-time.After(time.Second):
		t.Fatal("expected automatic flush after reaching batch size")
	}
	deadline := time.Now().Add(time.Second)
	for writer.Pending() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond * 5)
	}
	if got := writer.Pending(); got != 0 {
		t.Fatalf("Pending() = %d, want 0", got)
	}
	if got := repo.callCount(); got != 1 {
		t.Fatalf("repository calls = %d, want 1", got)
	}
}

func TestBulkWriterFlushOnInterval(t *testing.T) {
	repo := &fakeScoreBatchRepository{called: make(chan struct{}, 1)}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{
		BatchSize: 10, FlushInterval: 20 * time.Millisecond, FlushTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())

	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-repo.called:
	case <-time.After(time.Second):
		t.Fatal("expected interval-based flush")
	}
}

func TestBulkWriterRetainsBatchAfterPersistenceFailure(t *testing.T) {
	repo := &fakeScoreBatchRepository{err: errors.New("database unavailable")}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{
		BatchSize: 10, FlushInterval: time.Hour, FlushTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		// Close will also report the expected repository error.
		_ = writer.Close(context.Background())
	}()

	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(context.Background()); err == nil {
		t.Fatal("expected flush error")
	}
	if got := writer.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1 after failure", got)
	}
}

func TestBulkWriterDeduplicatesByApplicationAndVersion(t *testing.T) {
	repo := &fakeScoreBatchRepository{}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{
		BatchSize: 10, FlushInterval: time.Hour, FlushTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())

	if err := writer.Add(context.Background(), testScoredApplication("same", 2)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(context.Background(), testScoredApplication("same", 1)); err != nil {
		t.Fatal(err)
	}
	if got := writer.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1", got)
	}
	if err := writer.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.calls) != 1 || len(repo.calls[0]) != 1 {
		t.Fatalf("expected one unique result in one batch")
	}
	if got := versionOf(repo.calls[0][0]); got != 2 {
		t.Fatalf("persisted version = %d, want 2", got)
	}
}

func TestBulkWriterRejectsInvalidAndClosedAdds(t *testing.T) {
	repo := &fakeScoreBatchRepository{}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Add(nil) error = %v", err)
	}
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err == nil {
		t.Fatal("expected Add after Close to fail")
	}
}

func TestBulkWriterDoesNotLoseNewerItemDuringFlush(t *testing.T) {
	started := make(chan struct{}, 1)
	continueWrite := make(chan struct{})
	repo := &blockingScoreBatchRepository{started: started, continueWrite: continueWrite}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{BatchSize: 10, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())

	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err != nil {
		t.Fatal(err)
	}
	flushDone := make(chan error, 1)
	go func() { flushDone <- writer.Flush(context.Background()) }()
	<-started
	if err := writer.Add(context.Background(), testScoredApplication("a1", 2)); err != nil {
		t.Fatal(err)
	}
	close(continueWrite)
	if err := <-flushDone; err != nil {
		t.Fatal(err)
	}
	if got := writer.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want newer version retained", got)
	}
}

type blockingScoreBatchRepository struct {
	started       chan struct{}
	continueWrite chan struct{}
}

func (b *blockingScoreBatchRepository) BatchUpdateScores(_ context.Context, _ []*models.Application) error {
	b.started <- struct{}{}
	<-b.continueWrite
	return nil
}

func TestBulkWriterCloseDrainsAllBatches(t *testing.T) {
	repo := &fakeScoreBatchRepository{}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{BatchSize: 2, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a1", "a2", "a3", "a4", "a5"} {
		if err := writer.Add(context.Background(), testScoredApplication(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := writer.Pending(); got != 0 {
		t.Fatalf("Pending() = %d, want 0", got)
	}
	if got := repo.callCount(); got != 3 {
		t.Fatalf("repository calls = %d, want 3", got)
	}
}

func TestBulkWriterCloseRetainsPendingOnFailure(t *testing.T) {
	repo := &fakeScoreBatchRepository{err: errors.New("database unavailable")}
	writer, err := NewBulkWriter(repo, BulkWriterOptions{BatchSize: 2, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Add(context.Background(), testScoredApplication("a1", 1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(context.Background()); err == nil {
		t.Fatal("expected close flush error")
	}
	if got := writer.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1", got)
	}
}
