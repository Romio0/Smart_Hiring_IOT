package handlers

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type ApplicationPublisher interface {
	PublishApplication(context.Context, kafka.ApplicationMessage) error
	PublishApplications(context.Context, []kafka.ApplicationMessage) error
}

type ApplicationStore interface {
	ReserveAndQueueApplication(context.Context, redis.QueuedApplicationInput) (redis.ReserveStatus, error)
	MarkApplicationFailed(context.Context, int64, string) (bool, error)
	GetApplicationRank(context.Context, int64, string) (*int64, error)
	SetDecision(context.Context, string, string, string) (string, error)
}

func (h *ApplicationHandlers) SetPublisher(publisher ApplicationPublisher) {
	h.publisher = publisher
}

func (h *ApplicationHandlers) SetStore(store ApplicationStore) {
	h.store = store
}

func (h *ApplicationHandlers) queue(w http.ResponseWriter, r *http.Request, apps []*models.Application) bool {
	if len(apps) == 0 {
		return true
	}

	if h.store != nil {
		for _, app := range apps {
			if _, err := h.store.ReserveAndQueueApplication(r.Context(), toQueuedInput(app)); err != nil {
				WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application was saved but could not be queued in Redis")
				return false
			}
		}
	}

	if h.publisher == nil {
		return true
	}

	messages := make([]kafka.ApplicationMessage, len(apps))
	for i, app := range apps {
		messages[i] = toKafkaMessage(app)
	}

	var err error
	if len(messages) == 1 {
		err = h.publisher.PublishApplication(r.Context(), messages[0])
	} else {
		err = h.publisher.PublishApplications(r.Context(), messages)
	}
	if err != nil {
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "application was saved but could not be queued for scoring")
		return false
	}
	return true
}

func (h *ApplicationHandlers) queueFailed(ctx context.Context, app *models.Application) {
	if h.store == nil {
		return
	}
	if _, err := h.store.ReserveAndQueueApplication(ctx, toQueuedInput(app)); err != nil {
		return
	}
	_, _ = h.store.MarkApplicationFailed(ctx, app.JobID, app.ApplicationID)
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
		return nil
	}
	return rank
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
