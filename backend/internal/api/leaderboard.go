package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/ranking"
)

// Route 12: Leaderboard (Ranking)
func (h *Handler) GetLeaderboard(w http.ResponseWriter, r *http.Request) {
	jobIDStr := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/"), "/")[0]
	jobID, err := strconv.ParseInt(jobIDStr, 10, 64)
	if err != nil {
		http.Error(w, `{"status": "error", "code": "INVALID_JOB_ID"}`, http.StatusBadRequest)
		return
	}

	limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
	if limit == 0 {
		limit = 20
	}

	offset, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	minScore, _ := strconv.ParseFloat(r.URL.Query().Get("min_score"), 64)
	decisionFilter := r.URL.Query().Get("decision")
	skillFilter := r.URL.Query().Get("skill")
	includeKnockedOut := r.URL.Query().Get("include_knocked_out") == "true"
	includeBreakdown := r.URL.Query().Get("include") == "breakdown"

	// Fetch from Redis sorted set
	entries, err := h.RankingSvc.GetRanking(r.Context(), jobID, offset, limit)
	if err != nil {
		http.Error(w, `{"status": "error", "code": "INTERNAL_ERROR"}`, http.StatusInternalServerError)
		return
	}

	// Get job for additional data
	job, err := h.JobRepo.GetByID(r.Context(), jobID)
	if err != nil {
		http.Error(w, `{"status": "error", "code": "JOB_NOT_FOUND"}`, http.StatusNotFound)
		return
	}

	// Get applications in parallel to get their details
	results := []map[string]interface{}{}
	rankingCount := 0

	for i, entry := range entries {
		app, err := h.AppRepo.GetByID(r.Context(), entry.Member.(string))
		if err != nil {
			continue
		}

		// Skip knocked out candidates unless explicitly requested
		if app.KnockedOut && !includeKnockedOut {
			continue
		}

		// Apply min_score filter
		if app.Score != nil && *app.Score < minScore {
			continue
		}

		// Apply decision filter
		if decisionFilter != "" && decisionFilter != "all" && app.Decision != strings.ToUpper(decisionFilter) {
			continue
		}

		// Apply skill filter
		if skillFilter != "" {
			hasSkill := false
			normalizedSkill := strings.ToLower(strings.TrimSpace(skillFilter))
			for _, s := range app.Skills {
				if strings.ToLower(strings.TrimSpace(s)) == normalizedSkill {
					hasSkill = true
					break
				}
			}
			if !hasSkill {
				continue
			}
		}

		rankingCount++

		result := map[string]interface{}{
			"rank":              i + 1,
			"application_id":   app.ApplicationID,
			"name":              app.CandidateName,
			"score":             app.Score,
			"decision":          app.Decision,
			"scored_version":    app.JobVersion,
			"knocked_out":       app.KnockedOut,
		}

		if includeBreakdown {
			result["breakdown"] = app.Breakdown
			result["matched_skills"] = app.MatchedSkills
			result["missing_skills"] = app.MissingSkills
		}

		if includeKnockedOut && app.KnockedOut {
			result["rank"] = nil
		}

		results = append(results, result)
	}

	// Get change sequence from ranking service
	changeSeq := h.RankingSvc.GetChangeSeq(r.Context(), jobID)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"job_id":         jobID,
		"job_version":    job.Version,
		"change_seq":     changeSeq,
		"generated_at":   time.Now().UTC().Format(time.RFC3339),
		"total_received": job.Counters.Received,
		"total_scored":   job.Counters.Scored,
		"total_ranked":   rankingCount,
		"limit":          limit,
		"offset":         offset,
		"entries":        results,
	})
}

// Route 13: Change feed (polling)
func (h *Handler) GetChanges(w http.ResponseWriter, r *http.Request) {
	jobIDStr := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/"), "/")[0]
	jobID, _ := strconv.ParseInt(jobIDStr, 10, 64)
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)

	// Fetch from Redis
	changes, err := h.RankingSvc.GetChanges(r.Context(), jobID, afterSeq)
	if err != nil {
		http.Error(w, `{"status": "error", "code": "INTERNAL_ERROR"}`, http.StatusInternalServerError)
		return
	}

	// Apply type filter if specified
	typeFilter := r.URL.Query().Get("types")
	if typeFilter != "" {
		filteredTypes := strings.Split(typeFilter, ",")
		var filtered []ranking.ChangeEvent
		for _, change := range changes {
			for _, t := range filteredTypes {
				if change.Type == t {
					filtered = append(filtered, change)
					break
				}
			}
		}
		changes = filtered
	}

	nextSeq := afterSeq
	if len(changes) > 0 {
		nextSeq = changes[len(changes)-1].Seq
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"job_id":    jobID,
		"next_seq":  nextSeq,
		"truncated": false,
		"changes":   changes,
	})
}