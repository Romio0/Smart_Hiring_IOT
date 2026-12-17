package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
)

const (
	maxDecisionBodyBytes = 16 << 10
	maxSkillFilters      = 20
	maxEventTypeFilters  = 20
	replayBatch          = 500
	sseWriteTimeout      = 15 * time.Second
)

type RankingHandlers struct {
	store         *redis.Store
	activeSSE     atomic.Int64
	pingInterval  time.Duration
	statsInterval time.Duration
}

func NewRankingHandlers(store *redis.Store) *RankingHandlers {
	return &RankingHandlers{
		store:         store,
		pingInterval:  15 * time.Second,
		statsInterval: 1 * time.Second,
	}
}

func (h *RankingHandlers) RegisterInto(rh *RouteHandlers) {
	rh.UpdateApplicationDecision = http.HandlerFunc(h.UpdateApplicationDecision)
	rh.GetLeaderboard = http.HandlerFunc(h.GetLeaderboard)
	rh.GetJobChanges = http.HandlerFunc(h.GetJobChanges)
	rh.StreamJobChanges = http.HandlerFunc(h.StreamJobChanges)
	rh.GetJobStats = http.HandlerFunc(h.GetJobStats)
}

func (h *RankingHandlers) ActiveSSEClients() int64 {
	return h.activeSSE.Load()
}

func (h *RankingHandlers) UpdateApplicationDecision(w http.ResponseWriter, r *http.Request) {
	appID := strings.TrimSpace(r.PathValue("application_id"))
	if appID == "" {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "application_id is required")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxDecisionBodyBytes)
	var body struct {
		Decision string `json:"decision"`
		Note     string `json:"note"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			WriteError(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE", "request body too large")
			return
		}
		WriteError(w, http.StatusBadRequest, "INVALID_JSON", "malformed JSON body")
		return
	}

	updated, err := h.store.SetDecision(r.Context(), appID, body.Decision, body.Note)
	if err != nil {
		switch {
		case errors.Is(err, redis.ErrInvalidDecision):
			WriteError(w, http.StatusUnprocessableEntity, "INVALID_DECISION", "decision must be NEW, SHORTLISTED, REJECTED, or HIRED")
		case errors.Is(err, redis.ErrNoteTooLong):
			WriteError(w, http.StatusUnprocessableEntity, "NOTE_TOO_LONG",
				fmt.Sprintf("note must be at most %d characters", redis.MaxDecisionNoteLen))
		case errors.Is(err, redis.ErrAppNotFound):
			WriteError(w, http.StatusNotFound, "APPLICATION_NOT_FOUND", "application not found")
		default:
			slog.Error("update decision failed", "application_id", appID, "err", err)
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to update decision")
		}
		return
	}

	WriteJSON(w, http.StatusOK, map[string]any{
		"status":         "updated",
		"application_id": appID,
		"decision":       updated,
	})
}

func (h *RankingHandlers) GetLeaderboard(w http.ResponseWriter, r *http.Request) {
	jobID, ok := parseJobIDParam(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()

	skills := q["skill"]
	if len(skills) > maxSkillFilters {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR",
			fmt.Sprintf("at most %d skill filters are allowed", maxSkillFilters))
		return
	}

	query := redis.LeaderboardQuery{
		Limit:    20,
		Offset:   0,
		MinScore: 0,
		Skills:   skills,
	}

	if raw := strings.ToUpper(strings.TrimSpace(q.Get("decision"))); raw != "" {
		switch raw {
		case "ALL":
		case "NEW", "SHORTLISTED", "REJECTED", "HIRED":
			query.Decision = raw
		default:
			WriteError(w, http.StatusUnprocessableEntity, "INVALID_DECISION", "invalid decision filter")
			return
		}
	}

	if raw := q.Get("limit"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 1 || v > 500 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "limit must be between 1 and 500")
			return
		}
		query.Limit = v
	}

	if raw := q.Get("offset"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "offset must be >= 0")
			return
		}
		query.Offset = v
	}

	if raw := q.Get("min_score"); raw != "" {
		v, err := strconv.ParseFloat(raw, 64)

		if err != nil || math.IsNaN(v) || v < 0 || v > 100 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "min_score must be between 0 and 100")
			return
		}
		query.MinScore = v
	}

	if raw := q.Get("include_knocked_out"); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "include_knocked_out must be true or false")
			return
		}
		query.IncludeKnockedOut = b
	}

	for _, part := range strings.Split(q.Get("include"), ",") {
		if strings.EqualFold(strings.TrimSpace(part), "breakdown") {
			query.IncludeBreakdown = true
		}
	}

	resp, err := h.store.GetLeaderboard(r.Context(), jobID, query)
	if err != nil {
		if errors.Is(err, redis.ErrJobNotFound) {
			WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
			return
		}
		slog.Error("get leaderboard failed", "job_id", jobID, "err", err)
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch leaderboard")
		return
	}

	WriteJSON(w, http.StatusOK, resp)
}

func (h *RankingHandlers) GetJobChanges(w http.ResponseWriter, r *http.Request) {
	jobID, ok := parseJobIDParam(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	var afterSeq int64
	if raw := q.Get("after_seq"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "after_seq must be >= 0")
			return
		}
		afterSeq = v
	}

	limit := 100
	if raw := q.Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 500 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "limit must be between 1 and 500")
			return
		}
		limit = v
	}

	types := parseEventTypes(q["types"])
	if len(types) > maxEventTypeFilters {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR",
			fmt.Sprintf("at most %d event types are allowed", maxEventTypeFilters))
		return
	}

	resp, err := h.store.GetChanges(r.Context(), jobID, afterSeq, limit, types)
	if err != nil {
		if errors.Is(err, redis.ErrJobNotFound) {
			WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
			return
		}
		slog.Error("get changes failed", "job_id", jobID, "err", err)
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch changes")
		return
	}

	WriteJSON(w, http.StatusOK, resp)
}

func (h *RankingHandlers) StreamJobChanges(w http.ResponseWriter, r *http.Request) {
	jobID, ok := parseJobIDParam(w, r)
	if !ok {
		return
	}

	ctx := r.Context()
	if _, err := h.store.GetJobCounters(ctx, jobID); err != nil {
		if errors.Is(err, redis.ErrJobNotFound) {
			WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
			return
		}
		slog.Error("stream: check job failed", "job_id", jobID, "err", err)
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to check job")
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		WriteError(w, http.StatusInternalServerError, "STREAM_UNSUPPORTED", "streaming unsupported")
		return
	}

	var lastSentSeq int64
	hasCursor := false
	if raw := strings.TrimSpace(r.Header.Get("Last-Event-ID")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid Last-Event-ID")
			return
		}
		lastSentSeq, hasCursor = v, true
	} else if raw := strings.TrimSpace(r.URL.Query().Get("after_seq")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "after_seq must be >= 0")
			return
		}
		lastSentSeq, hasCursor = v, true
	}

	types := parseEventTypes(r.URL.Query()["types"])
	if len(types) > maxEventTypeFilters {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR",
			fmt.Sprintf("at most %d event types are allowed", maxEventTypeFilters))
		return
	}
	typeFilter := make(map[string]struct{}, len(types))
	for _, t := range types {
		typeFilter[t] = struct{}{}
	}

	pubsub := h.store.SubscribeChanges(ctx, jobID)
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		slog.Error("stream: subscribe failed", "job_id", jobID, "err", err)
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to subscribe to job events")
		return
	}

	if !hasCursor {
		counters, err := h.store.GetJobCounters(ctx, jobID)
		if err != nil {
			if errors.Is(err, redis.ErrJobNotFound) {
				WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
				return
			}
			slog.Error("stream: read counters failed", "job_id", jobID, "err", err)
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to check job")
			return
		}
		lastSentSeq = counters.ChangeSeq
	}

	rc := http.NewResponseController(w)

	_ = rc.SetWriteDeadline(time.Time{})
	armWrite := func() { _ = rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout)) }

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	armWrite()
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	h.activeSSE.Add(1)
	defer h.activeSSE.Add(-1)

	replay := func() error {
		for {
			batch, err := h.store.GetChanges(ctx, jobID, lastSentSeq, replayBatch, types)
			if err != nil {
				return err
			}
			if batch.Truncated {
				armWrite()
				payload := fmt.Sprintf(`{"reason":"feed_truncated","after_seq":%d}`, lastSentSeq)
				if err := writeSSEFrame(w, flusher, 0, "RESYNC", payload); err != nil {
					return err
				}
			}
			for _, ev := range batch.Changes {
				rawBytes, err := json.Marshal(ev)
				if err != nil {
					continue
				}
				evType, _ := ev["type"].(string)
				armWrite()
				if err := writeSSEFrame(w, flusher, extractEventSeq(ev["seq"]), evType, string(rawBytes)); err != nil {
					return err
				}
			}
			if batch.NextSeq <= lastSentSeq || len(batch.Changes) < replayBatch {
				if batch.NextSeq > lastSentSeq {
					lastSentSeq = batch.NextSeq
				}
				return nil
			}
			lastSentSeq = batch.NextSeq
		}
	}

	if hasCursor {
		if err := replay(); err != nil {

			slog.Error("stream: replay failed", "job_id", jobID, "err", err)
			return
		}
	}

	msgCh := pubsub.Channel()
	pingTicker := time.NewTicker(h.pingInterval)
	defer pingTicker.Stop()
	statsTicker := time.NewTicker(h.statsInterval)
	defer statsTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case msg, open := <-msgCh:
			if !open {
				return
			}
			seq, evType := parseSSEPayloadHeader(msg.Payload)
			if seq <= lastSentSeq {
				continue
			}
			if seq > lastSentSeq+1 {
				if err := replay(); err != nil {
					slog.Error("stream: backfill failed", "job_id", jobID, "err", err)
					return
				}
				if seq <= lastSentSeq {
					continue
				}
			}
			lastSentSeq = seq

			if len(typeFilter) > 0 {
				if _, match := typeFilter[strings.ToUpper(evType)]; !match {
					continue
				}
			}
			armWrite()
			if err := writeSSEFrame(w, flusher, seq, evType, msg.Payload); err != nil {
				return
			}

		case <-statsTicker.C:
			st, err := h.store.GetLiveStreamStats(ctx, jobID)
			if err != nil {
				if errors.Is(err, redis.ErrJobNotFound) {
					armWrite()
					_, _ = fmt.Fprint(w, "event: JOB_GONE\ndata: {}\n\n")
					flusher.Flush()
					return
				}
				continue
			}
			b, err := json.Marshal(st)
			if err != nil {
				continue
			}
			armWrite()
			if _, err := fmt.Fprintf(w, "event: STATS\ndata: %s\n\n", b); err != nil {
				return
			}
			flusher.Flush()

		case <-pingTicker.C:
			armWrite()
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *RankingHandlers) GetJobStats(w http.ResponseWriter, r *http.Request) {
	jobID, ok := parseJobIDParam(w, r)
	if !ok {
		return
	}

	resp, err := h.store.GetJobStats(r.Context(), jobID)
	if err != nil {
		if errors.Is(err, redis.ErrJobNotFound) {
			WriteError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
			return
		}
		slog.Error("get job stats failed", "job_id", jobID, "err", err)
		WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch job stats")
		return
	}

	WriteJSON(w, http.StatusOK, resp)
}

func parseJobIDParam(w http.ResponseWriter, r *http.Request) (int64, bool) {
	raw := strings.TrimSpace(r.PathValue("job_id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", "job_id must be a positive integer")
		return 0, false
	}
	return id, true
}

func parseEventTypes(values []string) []string {
	var out []string
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			p := strings.ToUpper(strings.TrimSpace(part))
			if p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

func writeSSEFrame(w http.ResponseWriter, flusher http.Flusher, seq int64, evType, payload string) error {
	evType = strings.NewReplacer("\r", "", "\n", "").Replace(evType)
	payload = strings.ReplaceAll(strings.ReplaceAll(payload, "\r\n", "\n"), "\n", "\ndata: ")

	var sb strings.Builder
	if seq > 0 {
		fmt.Fprintf(&sb, "id: %d\n", seq)
	}
	if evType != "" {
		fmt.Fprintf(&sb, "event: %s\n", evType)
	}
	fmt.Fprintf(&sb, "data: %s\n\n", payload)

	if _, err := fmt.Fprint(w, sb.String()); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func parseSSEPayloadHeader(raw string) (int64, string) {
	var head struct {
		Seq  int64  `json:"seq"`
		Type string `json:"type"`
	}
	_ = json.Unmarshal([]byte(raw), &head)
	return head.Seq, head.Type
}

func extractEventSeq(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
