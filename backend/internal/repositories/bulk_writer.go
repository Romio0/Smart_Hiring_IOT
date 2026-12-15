package repositories

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type BulkWriterOptions struct {
	BatchSize     int
	FlushInterval time.Duration
	FlushTimeout  time.Duration
}

type BulkWriter struct {
	repo ScoreBatchRepository
	opts BulkWriterOptions

	mu       sync.Mutex
	flushMu  sync.Mutex
	pending  map[string]*models.Application
	order    []string
	closed   bool
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func NewBulkWriter(repo ScoreBatchRepository, options BulkWriterOptions) (*BulkWriter, error) {
	if repo == nil {
		return nil, errors.New("bulk writer repository is nil")
	}
	if options.BatchSize == 0 {
		options.BatchSize = 200
	}
	if options.FlushInterval == 0 {
		options.FlushInterval = 250 * time.Millisecond
	}
	if options.FlushTimeout == 0 {
		options.FlushTimeout = 15 * time.Second
	}
	if options.BatchSize < 1 || options.FlushInterval < 0 || options.FlushTimeout <= 0 {
		return nil, errors.New("invalid bulk writer options")
	}

	w := &BulkWriter{
		repo:    repo,
		opts:    options,
		pending: make(map[string]*models.Application),
		wake:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go w.run()
	return w, nil
}

func (w *BulkWriter) Add(ctx context.Context, app *models.Application) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if app == nil || app.ApplicationID == "" {
		return ErrInvalidInput
	}

	copyOfApp := app.Clone()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("bulk writer is closed")
	}

	current, exists := w.pending[copyOfApp.ApplicationID]
	if !exists {
		w.order = append(w.order, copyOfApp.ApplicationID)
		w.pending[copyOfApp.ApplicationID] = copyOfApp
	} else if versionOf(copyOfApp) >= versionOf(current) {
		w.pending[copyOfApp.ApplicationID] = copyOfApp
	}

	if len(w.pending) >= w.opts.BatchSize {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (w *BulkWriter) Flush(ctx context.Context) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.mu.Lock()
	batch := make([]*models.Application, 0, w.opts.BatchSize)
	ids := make([]string, 0, w.opts.BatchSize)
	for _, id := range w.order {
		app, ok := w.pending[id]
		if !ok {
			continue
		}
		batch = append(batch, app)
		ids = append(ids, id)
		if len(batch) == w.opts.BatchSize {
			break
		}
	}
	w.mu.Unlock()

	if len(batch) == 0 {
		return nil
	}
	if err := w.repo.BatchUpdateScores(ctx, batch); err != nil {
		return fmt.Errorf("flush %d application score(s): %w", len(batch), err)
	}

	w.mu.Lock()
	for i, id := range ids {
		// Do not remove a newer item that arrived while this batch was writing.
		if w.pending[id] == batch[i] {
			delete(w.pending, id)
		}
	}
	w.compactOrderLocked()
	w.mu.Unlock()
	return nil
}

func (w *BulkWriter) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.pending)
}

func (w *BulkWriter) Close(ctx context.Context) error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()

	w.stopOnce.Do(func() { close(w.stop) })
	<-w.done

	for w.Pending() > 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("close bulk writer with %d pending application(s): %w", w.Pending(), err)
		}
		before := w.Pending()
		if err := w.Flush(ctx); err != nil {
			return fmt.Errorf("final bulk writer flush (%d pending): %w", w.Pending(), err)
		}
		if w.Pending() >= before {
			return fmt.Errorf("bulk writer made no progress; %d application(s) remain pending", w.Pending())
		}
	}
	return nil
}

func (w *BulkWriter) run() {
	defer close(w.done)
	ticker := time.NewTicker(w.opts.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.flushInBackground()
		case <-w.wake:
			w.flushInBackground()
		case <-w.stop:
			return
		}
	}
}

func (w *BulkWriter) flushInBackground() {
	ctx, cancel := context.WithTimeout(context.Background(), w.opts.FlushTimeout)
	defer cancel()
	if err := w.Flush(ctx); err != nil {
		return
	}
}

func (w *BulkWriter) compactOrderLocked() {
	if len(w.order) == 0 {
		return
	}
	compacted := make([]string, 0, len(w.pending))
	for _, id := range w.order {
		if _, exists := w.pending[id]; exists {
			compacted = append(compacted, id)
		}
	}
	w.order = compacted
}

func versionOf(app *models.Application) int32 {
	if app == nil || app.ScoredVersion == nil {
		return 0
	}
	return *app.ScoredVersion
}
