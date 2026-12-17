package handlers

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

const queueTimeout = 5 * time.Second

type ApplicationPublisher interface {
	PublishApplication(context.Context, kafka.ApplicationMessage) error
	PublishApplications(context.Context, []kafka.ApplicationMessage) error
}

type ApplicationStore interface {
	ReserveAndQueueApplication(context.Context, redis.QueuedApplicationInput) (redis.ReserveStatus, error)
	RollbackQueuedApplication(context.Context, int64, string, string) error
	MarkApplicationFailed(context.Context, int64, string) (bool, error)
	GetApplicationRank(context.Context, int64, string) (*int64, error)
	GetApplicationRanks(context.Context, int64, []string) (map[string]int64, error)
	SetDecision(context.Context, string, string, string) (string, error)
}

type JobSyncer func(context.Context, int64) error

type applicationDeleter interface {
	Delete(context.Context, string) error
}

func (h *ApplicationHandlers) SetPublisher(publisher ApplicationPublisher) {
	h.publisher = publisher
}

func (h *ApplicationHandlers) SetStore(store ApplicationStore) {
	h.store = store
}

func (h *ApplicationHandlers) SetJobSyncer(syncer JobSyncer) {
	h.syncJob = syncer
}

func (h *ApplicationHandlers) queue(w http.ResponseWriter, r *http.Request, apps []*models.Application, single bool) bool {
	if len(apps) == 0 {
		return true
	}

	kept := apps
	if h.store != nil {
		var status redis.ReserveStatus
		var err error
		kept, status, err = h.reserveAll(r.Context(), apps)
		if err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application could not be queued, please retry")
			return false
		}
		if single && len(kept) == 0 {
			writeReserveError(w, status)
			return false
		}
	}

	if h.publisher == nil || len(kept) == 0 {
		return true
	}

	messages := make([]kafka.ApplicationMessage, len(kept))
	for i, app := range kept {
		messages[i] = toKafkaMessage(app)
	}

	ctx, cancel := context.WithTimeout(r.Context(), queueTimeout)
	defer cancel()

	var err error
	if len(messages) == 1 {
		err = h.publisher.PublishApplication(ctx, messages[0])
	} else {
		err = h.publisher.PublishApplications(ctx, messages)
	}
	if err != nil {
		log.Printf("publish applications failed, undoing %d: %v", len(kept), err)
		for _, app := range kept {
			h.undo(app, true)
		}
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application could not be queued for scoring, please retry")
		return false
	}
	return true
}

func (h *ApplicationHandlers) reserveAll(ctx context.Context, apps []*models.Application) ([]*models.Application, redis.ReserveStatus, error) {
	kept := make([]*models.Application, 0, len(apps))
	var lastStatus redis.ReserveStatus

	for i, app := range apps {
		status, err := h.reserve(ctx, app)
		if err != nil {
			for _, done := range kept {
				h.undo(done, true)
			}
			for _, rest := range apps[i:] {
				h.undo(rest, false)
			}
			return nil, "", err
		}
		switch status {
		case redis.ReserveAccepted, redis.ReserveReplay:
			kept = append(kept, app)
		default:
			lastStatus = status
			h.undo(app, false)
		}
	}
	return kept, lastStatus, nil
}

func (h *ApplicationHandlers) reserve(ctx context.Context, app *models.Application) (redis.ReserveStatus, error) {
	status, err := h.store.ReserveAndQueueApplication(ctx, toQueuedInput(app))
	if err != nil || status != redis.ReserveJobNotFound || h.syncJob == nil {
		return status, err
	}
	if err := h.syncJob(ctx, app.JobID); err != nil {
		return "", err
	}
	return h.store.ReserveAndQueueApplication(ctx, toQueuedInput(app))
}

func (h *ApplicationHandlers) undo(app *models.Application, reserved bool) {
	ctx, cancel := context.WithTimeout(context.Background(), queueTimeout)
	defer cancel()

	if reserved && h.store != nil {
		if err := h.store.RollbackQueuedApplication(ctx, app.JobID, app.ApplicationID, app.Email); err != nil {
			log.Printf("undo redis reservation for %s failed: %v", app.ApplicationID, err)
		}
	}
	if deleter, ok := h.repo.(applicationDeleter); ok {
		if err := deleter.Delete(ctx, app.ApplicationID); err != nil {
			log.Printf("undo saved application %s failed: %v", app.ApplicationID, err)
		}
	}
}

func writeReserveError(w http.ResponseWriter, status redis.ReserveStatus) {
	switch status {
	case redis.ReserveJobNotFound:
		WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
	case redis.ReserveJobClosed:
		WriteError(w, http.StatusConflict, "JOB_CLOSED", "job is closed")
	case redis.ReserveDuplicateEmail:
		WriteError(w, http.StatusConflict, "DUPLICATE_APPLICATION", "candidate already applied to this job")
	case redis.ReserveAppIDConflict:
		WriteError(w, http.StatusConflict, "DUPLICATE_APPLICATION", "application_id already exists")
	default:
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application could not be queued, please retry")
	}
}

func (h *ApplicationHandlers) queueFailed(ctx context.Context, app *models.Application) {
	if h.store == nil {
		return
	}
	status, err := h.reserve(ctx, app)
	if err != nil {
		log.Printf("queue failed upload %s: %v", app.ApplicationID, err)
		return
	}
	if status != redis.ReserveAccepted && status != redis.ReserveReplay {
		return
	}
	if _, err := h.store.MarkApplicationFailed(ctx, app.JobID, app.ApplicationID); err != nil {
		log.Printf("mark failed upload %s: %v", app.ApplicationID, err)
	}
}

func (h *ApplicationHandlers) syncDecision(ctx context.Context, id string, decision models.ApplicationDecision, note *string) error {
	if h.store == nil {
		return nil
	}
	text := ""
	if note != nil {
		text = *note
	}
	_, err := h.store.SetDecision(ctx, id, string(decision), text)
	if errors.Is(err, redis.ErrAppNotFound) {
		return nil
	}
	return err
}

func (h *ApplicationHandlers) rank(ctx context.Context, app *models.Application) *int64 {
	if h.store == nil || app.KnockedOut || app.ProcessingStatus != models.ProcessingStatusScored {
		return nil
	}
	rank, err := h.store.GetApplicationRank(ctx, app.JobID, app.ApplicationID)
	if err != nil {
		log.Printf("rank lookup for %s failed: %v", app.ApplicationID, err)
		return nil
	}
	return rank
}

func (h *ApplicationHandlers) ranks(ctx context.Context, jobID int64, apps []models.Application) map[string]int64 {
	if h.store == nil {
		return nil
	}
	ids := make([]string, 0, len(apps))
	for _, app := range apps {
		if !app.KnockedOut && app.ProcessingStatus == models.ProcessingStatusScored {
			ids = append(ids, app.ApplicationID)
		}
	}
	ranks, err := h.store.GetApplicationRanks(ctx, jobID, ids)
	if err != nil {
		log.Printf("rank lookup for job %d failed: %v", jobID, err)
		return nil
	}
	return ranks
}

func toQueuedInput(app *models.Application) redis.QueuedApplicationInput {
	in := redis.QueuedApplicationInput{
		JobID:         app.JobID,
		ApplicationID: app.ApplicationID,
		Name:          app.Name,
		Email:         app.Email,
		AppliedAt:     app.AppliedAt,
	}
	if app.Phone != nil {
		in.Phone = *app.Phone
	}
	if app.Location != nil {
		in.Location = *app.Location
	}
	return in
}

func toKafkaMessage(app *models.Application) kafka.ApplicationMessage {
	msg := kafka.ApplicationMessage{
		ApplicationID: app.ApplicationID,
		Candidate:     kafka.Candidate{Name: app.Name, Email: app.Email},
		CVText:        app.CVText,
		Skills:        app.Skills,
		JobID:         app.JobID,
		ReceivedAt:    time.Now().UTC(),
	}
	if app.YearsExperience > 0 {
		years := app.YearsExperience
		msg.YearsExperience = &years
	}
	if app.Education != "" && app.Education != models.EducationNone {
		msg.Education = string(app.Education)
	}
	if app.Phone != nil {
		msg.Candidate.Phone = *app.Phone
	}
	if app.Location != nil {
		msg.Candidate.Location = *app.Location
	}
	if !app.AppliedAt.IsZero() {
		submitted := app.AppliedAt
		msg.SubmittedAt = &submitted
	}
	return msg
}
