package workers

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type rescoreTestApplicationRepo struct {
	applications []models.Application
}

func (r *rescoreTestApplicationRepo) ListForRescoring(
	ctx context.Context,
	jobID int64,
	limit int,
	offset int,
) ([]models.Application, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if offset >= len(r.applications) {
		return nil, nil
	}

	end := offset + limit
	if end > len(r.applications) {
		end = len(r.applications)
	}

	return r.applications[offset:end], nil
}

type rescoreTestJobRepo struct {
	job *models.Job
	err error
}

func (r *rescoreTestJobRepo) GetByID(
	ctx context.Context,
	jobID int64,
) (*models.Job, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.job, nil
}

type rescoreTestPublisher struct {
	messages  []kafka.ApplicationMessage
	batches   [][]kafka.ApplicationMessage
	err       error
	onPublish func([]kafka.ApplicationMessage)
}

func (p *rescoreTestPublisher) PublishApplications(
	ctx context.Context,
	messages []kafka.ApplicationMessage,
) error {
	if p.err != nil {
		return p.err
	}

	batch := append([]kafka.ApplicationMessage(nil), messages...)
	p.batches = append(p.batches, batch)
	p.messages = append(p.messages, batch...)

	if p.onPublish != nil {
		p.onPublish(batch)
	}

	return nil
}

type rescoreTestEventStore struct {
	states        map[string]map[string]string
	eventCount    int
	eventJobID    int64
	eventVersion  int
	eventRescored int64
	err           error
}

func (s *rescoreTestEventStore) GetApplicationHash(
	ctx context.Context,
	applicationID string,
) (map[string]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	if state, ok := s.states[applicationID]; ok {
		return state, nil
	}
	return map[string]string{}, nil
}

func (s *rescoreTestEventStore) EmitRescoreCompleted(
	ctx context.Context,
	jobID int64,
	version int,
	rescored int64,
) (int64, error) {
	if s.err != nil {
		return 0, s.err
	}

	s.eventCount++
	s.eventJobID = jobID
	s.eventVersion = version
	s.eventRescored = rescored

	return int64(s.eventCount), nil
}

func newRescoreTestApplication(id string, jobID int64) models.Application {
	return models.Application{
		ApplicationID: id,
		JobID:         jobID,
		Name:          "Test Candidate " + id,
		Email:         id + "@example.com",
		CVText:        "Go developer with backend experience",
		AppliedAt:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		Skills:        []string{"Go", "PostgreSQL"},
	}
}

func newRescoreTestCoordinator(
	apps []models.Application,
	version int32,
) (*RescoreCoordinator, *rescoreTestPublisher, *rescoreTestEventStore) {
	const jobID = int64(2001)

	appRepo := &rescoreTestApplicationRepo{
		applications: apps,
	}
	jobRepo := &rescoreTestJobRepo{
		job: &models.Job{
			JobID:   jobID,
			Version: version,
		},
	}
	publisher := &rescoreTestPublisher{}
	events := &rescoreTestEventStore{
		states: make(map[string]map[string]string),
	}

	publisher.onPublish = func(messages []kafka.ApplicationMessage) {
		for _, message := range messages {

			// Simulate the scoring worker updating PostgreSQL.
			for i := range appRepo.applications {
				if appRepo.applications[i].ApplicationID == message.ApplicationID {
					scoredVersion := version

					appRepo.applications[i].ScoredVersion = &scoredVersion
					appRepo.applications[i].ProcessingStatus = models.ProcessingStatusScored
					break
				}
			}

			// Simulate the scoring worker updating Redis.
			events.states[message.ApplicationID] = map[string]string{
				"job_id":            "2001",
				"processing_status": string(models.ProcessingStatusScored),
				"scored_version":    fmt.Sprint(version),
			}
		}
	}

	coordinator, err := NewRescoreCoordinator(
		appRepo,
		jobRepo,
		publisher,
		events,
	)
	if err != nil {
		panic(err)
	}

	coordinator.batchSize = 2
	coordinator.pollInterval = 5 * time.Millisecond
	coordinator.waitTimeout = time.Second

	return coordinator, publisher, events
}

func TestRescoreCoordinatorPublishesApplicationsInBatches(t *testing.T) {
	apps := []models.Application{
		newRescoreTestApplication("app-1", 2001),
		newRescoreTestApplication("app-2", 2001),
		newRescoreTestApplication("app-3", 2001),
	}

	coordinator, publisher, events := newRescoreTestCoordinator(apps, 2)

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 2,
		},
	)
	if err != nil {
		t.Fatalf("HandleRescore: %v", err)
	}

	if len(publisher.messages) != 3 {
		t.Fatalf("published messages = %d, want 3", len(publisher.messages))
	}

	if len(publisher.batches) != 2 {
		t.Fatalf("published batches = %d, want 2", len(publisher.batches))
	}

	if len(publisher.batches[0]) != 2 ||
		len(publisher.batches[1]) != 1 {
		t.Fatalf("unexpected batch sizes: %d and %d",
			len(publisher.batches[0]),
			len(publisher.batches[1]),
		)
	}

	if events.eventCount != 1 {
		t.Fatalf("completion events = %d, want 1", events.eventCount)
	}

	if events.eventJobID != 2001 ||
		events.eventVersion != 2 ||
		events.eventRescored != 3 {
		t.Fatalf("unexpected completion event: job=%d version=%d rescored=%d",
			events.eventJobID,
			events.eventVersion,
			events.eventRescored,
		)
	}
}

func TestRescoreCoordinatorSkipsSupersededVersion(t *testing.T) {
	coordinator, publisher, events := newRescoreTestCoordinator(nil, 3)

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 2,
		},
	)
	if err != nil {
		t.Fatalf("HandleRescore: %v", err)
	}

	if len(publisher.messages) != 0 {
		t.Fatalf("published %d messages, want 0", len(publisher.messages))
	}

	if events.eventCount != 0 {
		t.Fatalf("completion events = %d, want 0", events.eventCount)
	}
}

func TestRescoreCoordinatorRejectsFutureVersion(t *testing.T) {
	coordinator, _, _ := newRescoreTestCoordinator(nil, 2)

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 3,
		},
	)
	if err == nil {
		t.Fatal("expected future version error")
	}
}

func TestRescoreCoordinatorDoesNotCompleteWhenPublishingFails(t *testing.T) {
	apps := []models.Application{
		newRescoreTestApplication("app-1", 2001),
	}

	coordinator, publisher, events := newRescoreTestCoordinator(apps, 2)
	publisher.err = errors.New("Kafka unavailable")

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 2,
		},
	)
	if err == nil {
		t.Fatal("expected publishing error")
	}

	if events.eventCount != 0 {
		t.Fatalf("completion events = %d, want 0", events.eventCount)
	}
}

func TestRescoreCoordinatorDoesNotCompleteWhenRedisFails(t *testing.T) {
	apps := []models.Application{
		newRescoreTestApplication("app-1", 2001),
	}

	coordinator, _, events := newRescoreTestCoordinator(apps, 2)
	events.err = errors.New("Redis unavailable")

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 2,
		},
	)
	if err == nil {
		t.Fatal("expected Redis error")
	}

	if events.eventCount != 0 {
		t.Fatalf("completion events = %d, want 0", events.eventCount)
	}
}

func TestRescoreCoordinatorDoesNotSkipApplicationsWhenResultsChange(t *testing.T) {
	apps := []models.Application{
		newRescoreTestApplication("app-1", 2001),
		newRescoreTestApplication("app-2", 2001),
		newRescoreTestApplication("app-3", 2001),
		newRescoreTestApplication("app-4", 2001),
		newRescoreTestApplication("app-5", 2001),
	}

	coordinator, publisher, _ := newRescoreTestCoordinator(apps, 2)

	err := coordinator.HandleRescore(
		context.Background(),
		kafka.RescoreMessage{
			JobID:   2001,
			Version: 2,
		},
	)
	if err != nil {
		t.Fatalf("HandleRescore: %v", err)
	}

	if len(publisher.messages) != 5 {
		t.Fatalf(
			"published messages = %d, want 5",
			len(publisher.messages),
		)
	}

	seen := make(map[string]bool)
	for _, message := range publisher.messages {
		if seen[message.ApplicationID] {
			t.Fatalf("application %s was published more than once", message.ApplicationID)
		}
		seen[message.ApplicationID] = true
	}
}

// Compile-time checks for the Redis result types used by the coordinator.
var _ *redisstore.ScoreApplyResult
