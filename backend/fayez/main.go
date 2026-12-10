package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
)

type Server struct {
	rdb *redis.Client
	db  *pgxpool.Pool
}

var validDecisions = map[string]bool{
	"NEW":         true,
	"SHORTLISTED": true,
	"REJECTED":    true,
	"HIRED":       true,
}

var scoreBuckets = []string{
	"0-10", "10-20", "20-30", "30-40", "40-50",
	"50-60", "60-70", "70-80", "80-90", "90-100",
}

func isoNow() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05Z")
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"status":  "error",
		"code":    code,
		"message": msg,
	})
}

func withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if os.Getenv("AUTH") == "1" {
			if r.Header.Get("X-API-Key") != os.Getenv("API_KEY") {
				writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid or missing X-API-Key")
				return
			}
		}
		next(w, r)
	}
}

// Redirect "/" directly to the first open job dashboard (default 2001)
func (s *Server) handleRootRedirect(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	target := "2001"
	if ids, err := s.rdb.SMembers(ctx, "jobs:open").Result(); err == nil && len(ids) > 0 {
		sort.Strings(ids)
		target = ids[0]
	} else if ids, err := s.rdb.SMembers(ctx, "jobs:ids").Result(); err == nil && len(ids) > 0 {
		sort.Strings(ids)
		target = ids[0]
	}
	http.Redirect(w, r, "/dashboard/"+target, http.StatusFound)
}

func (s *Server) emitChangeEvent(ctx context.Context, jobID int64, eventType string, extra map[string]any, persistPG bool) (map[string]any, error) {
	seq, err := s.rdb.HIncrBy(ctx, fmt.Sprintf("job:%d", jobID), "change_seq", 1).Result()
	if err != nil {
		return nil, err
	}

	ev := map[string]any{
		"seq":  seq,
		"type": eventType,
		"ts":   isoNow(),
	}
	for k, v := range extra {
		ev[k] = v
	}

	raw, _ := json.Marshal(ev)
	pipe := s.rdb.TxPipeline()
	pipe.RPush(ctx, fmt.Sprintf("job:%d:changes", jobID), string(raw))
	pipe.LTrim(ctx, fmt.Sprintf("job:%d:changes", jobID), -10000, -1)
	pipe.Publish(ctx, fmt.Sprintf("job:%d:pub", jobID), string(raw))
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	if persistPG {
		_, err = s.db.Exec(ctx,
			`INSERT INTO job_changes (job_id, seq, type, payload, ts)
			 VALUES ($1, $2, $3, $4::jsonb, now())
			 ON CONFLICT (job_id, seq) DO NOTHING`,
			jobID, seq, eventType, string(raw),
		)
		if err != nil {
			return nil, err
		}
	}
	return ev, nil
}

// Route 11: PATCH /api/v1/applications/{application_id}/decision
func (s *Server) handleSetDecision(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	appID := r.PathValue("application_id")

	var body struct {
		Decision string  `json:"decision"`
		Note     *string `json:"note"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
		return
	}

	decision := strings.ToUpper(strings.TrimSpace(body.Decision))
	if !validDecisions[decision] {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_DECISION", "decision must be NEW, SHORTLISTED, REJECTED, or HIRED")
		return
	}

	var jobID int64
	var oldDecision string

	appMap, err := s.rdb.HGetAll(ctx, "app:"+appID).Result()
	if err == nil && len(appMap) > 0 {
		jobID, _ = strconv.ParseInt(appMap["job_id"], 10, 64)
		oldDecision = appMap["decision"]
		if oldDecision == "" {
			oldDecision = "NEW"
		}
	} else {
		err = s.db.QueryRow(ctx,
			"SELECT job_id, decision FROM applications WHERE application_id = $1", appID,
		).Scan(&jobID, &oldDecision)
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, http.StatusNotFound, "APPLICATION_NOT_FOUND", "application not found")
			return
		} else if err != nil {
			writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", err.Error())
			return
		}
	}

	_ = s.rdb.HSet(ctx, "app:"+appID, "decision", decision).Err()

	if oldDecision != decision {
		pipe := s.rdb.Pipeline()
		if oldDecision == "SHORTLISTED" || oldDecision == "REJECTED" || oldDecision == "HIRED" {
			pipe.HIncrBy(ctx, fmt.Sprintf("job:%d", jobID), strings.ToLower(oldDecision), -1)
		}
		if decision == "SHORTLISTED" || decision == "REJECTED" || decision == "HIRED" {
			pipe.HIncrBy(ctx, fmt.Sprintf("job:%d", jobID), strings.ToLower(decision), 1)
		}
		_, _ = pipe.Exec(ctx)
	}

	_, err = s.db.Exec(ctx,
		"UPDATE applications SET decision = $1, decision_note = COALESCE($2, decision_note) WHERE application_id = $3",
		decision, body.Note, appID,
	)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", err.Error())
		return
	}

	_, _ = s.emitChangeEvent(ctx, jobID, "DECISION_CHANGED", map[string]any{
		"application_id": appID,
		"decision":       decision,
	}, true)

	writeJSON(w, http.StatusOK, map[string]string{
		"status":         "updated",
		"application_id": appID,
		"decision":       decision,
	})
}

// Route 12: GET /api/v1/jobs/{job_id}/leaderboard
func (s *Server) handleLeaderboard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid job_id")
		return
	}

	job, err := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d", jobID)).Result()
	if err != nil || len(job) == 0 {
		writeError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
		return
	}

	limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
	if limit <= 0 || limit > 500 {
		limit = 20
	}
	offset, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if offset < 0 {
		offset = 0
	}

	blind := job["blind_review"] == "true"
	totalRanked, _ := s.rdb.ZCard(ctx, fmt.Sprintf("job:%d:rank", jobID)).Result()
	appIDs, _ := s.rdb.ZRange(ctx, fmt.Sprintf("job:%d:rank", jobID), offset, offset+limit-1).Result()

	entries := make([]map[string]any, 0, len(appIDs))
	if len(appIDs) > 0 {
		pipe := s.rdb.Pipeline()
		cmds := make([]*redis.MapStringStringCmd, len(appIDs))
		for i, aid := range appIDs {
			cmds[i] = pipe.HGetAll(ctx, "app:"+aid)
		}
		_, _ = pipe.Exec(ctx)

		for i, aid := range appIDs {
			data, _ := cmds[i].Result()
			if len(data) == 0 {
				continue
			}
			score, _ := strconv.ParseFloat(data["score"], 64)
			sv, _ := strconv.Atoi(data["scored_version"])
			name := data["name"]
			if blind {
				name = "Candidate " + aid
			}
			dec := data["decision"]
			if dec == "" {
				dec = "NEW"
			}
			entries = append(entries, map[string]any{
				"rank":           offset + int64(i) + 1,
				"application_id": aid,
				"name":           name,
				"score":          score,
				"decision":       dec,
				"scored_version": sv,
			})
		}
	}

	ver, _ := strconv.Atoi(job["version"])
	cseq, _ := strconv.ParseInt(job["change_seq"], 10, 64)
	rec, _ := strconv.ParseInt(job["received"], 10, 64)
	scored, _ := strconv.ParseInt(job["scored"], 10, 64)

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":         jobID,
		"job_version":    ver,
		"change_seq":     cseq,
		"generated_at":   isoNow(),
		"total_received": rec,
		"total_scored":   scored,
		"total_ranked":   totalRanked,
		"limit":          limit,
		"offset":         offset,
		"entries":        entries,
	})
}

// Route 13: GET /api/v1/jobs/{job_id}/changes
func (s *Server) handleChanges(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid job_id")
		return
	}

	job, err := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d", jobID)).Result()
	if err != nil || len(job) == 0 {
		writeError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
		return
	}

	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	allowed := map[string]bool{}
	if typesParam := r.URL.Query().Get("types"); typesParam != "" {
		for _, t := range strings.Split(typesParam, ",") {
			t = strings.TrimSpace(t)
			if t != "" {
				allowed[t] = true
			}
		}
	}

	rawItems, _ := s.rdb.LRange(ctx, fmt.Sprintf("job:%d:changes", jobID), 0, -1).Result()
	parsed := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		var ev map[string]any
		if json.Unmarshal([]byte(raw), &ev) == nil {
			parsed = append(parsed, ev)
		}
	}

	truncated := false
	if len(parsed) > 0 && afterSeq > 0 {
		if firstSeq, ok := parsed[0]["seq"].(float64); ok && int64(firstSeq) > afterSeq+1 {
			truncated = true
		}
	}

	changes := make([]map[string]any, 0)
	nextSeq := afterSeq
	for _, ev := range parsed {
		seq := int64(ev["seq"].(float64))
		if seq <= afterSeq {
			continue
		}
		nextSeq = seq
		evType, _ := ev["type"].(string)
		if len(allowed) == 0 || allowed[evType] {
			changes = append(changes, ev)
		}
		if len(changes) >= limit {
			break
		}
	}

	currentSeq, _ := strconv.ParseInt(job["change_seq"], 10, 64)
	if len(changes) == 0 && currentSeq > nextSeq {
		nextSeq = currentSeq
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":    jobID,
		"next_seq":  nextSeq,
		"truncated": truncated,
		"changes":   changes,
	})
}

// Route 14: GET /api/v1/jobs/{job_id}/stream (SSE)
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid job_id")
		return
	}

	exists, _ := s.rdb.Exists(ctx, fmt.Sprintf("job:%d", jobID)).Result()
	if exists == 0 {
		writeError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "STREAM_ERROR", "streaming unsupported")
		return
	}

	allowed := map[string]bool{}
	if typesParam := r.URL.Query().Get("types"); typesParam != "" {
		for _, t := range strings.Split(typesParam, ",") {
			if t = strings.TrimSpace(t); t != "" {
				allowed[t] = true
			}
		}
	}

	var resumeSeq int64 = -1
	if lastID := r.Header.Get("Last-Event-ID"); lastID != "" {
		if v, err := strconv.ParseInt(lastID, 10, 64); err == nil {
			resumeSeq = v
		}
	} else if after := r.URL.Query().Get("after_seq"); after != "" {
		if v, err := strconv.ParseInt(after, 10, 64); err == nil {
			resumeSeq = v
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	var lastSentSeq int64 = 0
	if resumeSeq >= 0 {
		lastSentSeq = resumeSeq
		rawItems, _ := s.rdb.LRange(ctx, fmt.Sprintf("job:%d:changes", jobID), 0, -1).Result()
		for _, raw := range rawItems {
			var ev map[string]any
			if json.Unmarshal([]byte(raw), &ev) != nil {
				continue
			}
			seq := int64(ev["seq"].(float64))
			evType, _ := ev["type"].(string)
			if seq > lastSentSeq {
				lastSentSeq = seq
				if len(allowed) == 0 || allowed[evType] {
					fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", seq, evType, raw)
				}
			}
		}
		flusher.Flush()
	}

	sub := s.rdb.Subscribe(ctx, fmt.Sprintf("job:%d:pub", jobID))
	defer sub.Close()
	ch := sub.Channel()

	statsTicker := time.NewTicker(1 * time.Second)
	defer statsTicker.Stop()
	pingTicker := time.NewTicker(15 * time.Second)
	defer pingTicker.Stop()

	prevScored := -1

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var ev map[string]any
			if json.Unmarshal([]byte(msg.Payload), &ev) != nil {
				continue
			}
			seq := int64(ev["seq"].(float64))
			evType, _ := ev["type"].(string)
			if seq > lastSentSeq {
				lastSentSeq = seq
				if len(allowed) == 0 || allowed[evType] {
					fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", seq, evType, msg.Payload)
					flusher.Flush()
				}
			}
		case <-statsTicker.C:
			job, _ := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d", jobID)).Result()
			rec, _ := strconv.Atoi(job["received"])
			sc, _ := strconv.Atoi(job["scored"])
			q, _ := strconv.Atoi(job["queued"])
			perSec := 0
			if prevScored >= 0 && sc >= prevScored {
				perSec = sc - prevScored
			}
			prevScored = sc

			payload, _ := json.Marshal(map[string]int{
				"received": rec, "scored": sc, "queued": q, "per_sec": perSec,
			})
			fmt.Fprintf(w, "event: STATS\ndata: %s\n\n", string(payload))
			flusher.Flush()
		case <-pingTicker.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

// Route 15: GET /api/v1/jobs/{job_id}/stats
func (s *Server) handleJobStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	jobID, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "invalid job_id")
		return
	}

	job, err := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d", jobID)).Result()
	if err != nil || len(job) == 0 {
		writeError(w, http.StatusNotFound, "JOB_NOT_FOUND", "job not found")
		return
	}

	histRaw, _ := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d:hist", jobID)).Result()
	skillsRaw, _ := s.rdb.HGetAll(ctx, fmt.Sprintf("job:%d:skills", jobID)).Result()

	histogram := make(map[string]int, len(scoreBuckets))
	totalScored, _ := strconv.Atoi(job["scored"])
	var weightedSum float64
	for idx, b := range scoreBuckets {
		cnt, _ := strconv.Atoi(histRaw[b])
		histogram[b] = cnt
		weightedSum += float64(idx*10+5) * float64(cnt)
	}

	avgScore := 0.0
	if totalScored > 0 {
		avgScore = math.Round((weightedSum/float64(totalScored))*100) / 100
	}

	percentile := func(p float64) float64 {
		if totalScored == 0 {
			return 0
		}
		target := int(math.Ceil(p * float64(totalScored)))
		cum := 0
		for idx, b := range scoreBuckets {
			cum += histogram[b]
			if cum >= target {
				return float64(idx*10 + 5)
			}
		}
		return 100
	}

	maxScore := 0.0
	if topIDs, _ := s.rdb.ZRange(ctx, fmt.Sprintf("job:%d:rank", jobID), 0, 0).Result(); len(topIDs) > 0 {
		if sc, err := s.rdb.HGet(ctx, "app:"+topIDs[0], "score").Result(); err == nil {
			maxScore, _ = strconv.ParseFloat(sc, 64)
		} else if !errors.Is(err, redis.Nil) {
			log.Println("redis error:", err)
		}
	}

	var reqs struct {
		RequiredSkills []struct {
			Name string `json:"name"`
		} `json:"required_skills"`
		NiceToHaveSkills []string `json:"nice_to_have_skills"`
	}
	_ = json.Unmarshal([]byte(job["requirements"]), &reqs)

	seen := map[string]bool{}
	var allSkills []string
	var reqNames []string
	for _, sk := range reqs.RequiredSkills {
		reqNames = append(reqNames, sk.Name)
		if !seen[sk.Name] {
			seen[sk.Name] = true
			allSkills = append(allSkills, sk.Name)
		}
	}
	for _, sk := range reqs.NiceToHaveSkills {
		if !seen[sk] {
			seen[sk] = true
			allSkills = append(allSkills, sk)
		}
	}

	skillCoverage := make([]map[string]any, 0, len(allSkills))
	for _, sk := range allSkills {
		cnt, _ := strconv.Atoi(skillsRaw[sk])
		frac := 0.0
		if totalScored > 0 {
			frac = math.Round((float64(cnt)/float64(totalScored))*10000) / 10000
		}
		skillCoverage = append(skillCoverage, map[string]any{
			"skill": sk, "candidates": cnt, "fraction": frac,
		})
	}

	type missItem struct {
		Skill   string `json:"skill"`
		Missing int    `json:"missing"`
	}
	mostMissing := make([]missItem, 0, len(reqNames))
	for _, sk := range reqNames {
		cnt, _ := strconv.Atoi(skillsRaw[sk])
		m := totalScored - cnt
		if m < 0 {
			m = 0
		}
		mostMissing = append(mostMissing, missItem{Skill: sk, Missing: m})
	}
	sort.Slice(mostMissing, func(i, j int) bool { return mostMissing[i].Missing > mostMissing[j].Missing })

	var appsPerMin int
	var scoredLast10s int
	_ = s.db.QueryRow(ctx,
		`SELECT
			COUNT(*) FILTER (WHERE applied_at >= now() - interval '1 minute'),
			COUNT(*) FILTER (WHERE scored_at  >= now() - interval '10 seconds')
		 FROM applications WHERE job_id = $1`, jobID,
	).Scan(&appsPerMin, &scoredLast10s)
	scoredPerSec := math.Round((float64(scoredLast10s)/10.0)*100) / 100

	toInt := func(k string) int { v, _ := strconv.Atoi(job[k]); return v }

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id": jobID,
		"funnel": map[string]int{
			"received":    toInt("received"),
			"queued":      toInt("queued"),
			"scored":      totalScored,
			"failed":      toInt("failed"),
			"knocked_out": toInt("knocked_out"),
			"shortlisted": toInt("shortlisted"),
			"rejected":    toInt("rejected"),
			"hired":       toInt("hired"),
		},
		"score_histogram":         histogram,
		"score":                   map[string]float64{"avg": avgScore, "p50": percentile(0.50), "p90": percentile(0.90), "max": maxScore},
		"skill_coverage":          skillCoverage,
		"most_missing_required":   mostMissing,
		"applications_per_minute": appsPerMin,
		"scored_per_sec":          scoredPerSec,
	})
}

// Route 18: GET /api/v1/health
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if err := s.rdb.Ping(ctx).Err(); err != nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "redis down: "+err.Error())
		return
	}
	if err := s.db.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "postgres down: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "time": isoNow()})
}

func seedMockData(ctx context.Context, rdb *redis.Client, db *pgxpool.Pool) error {
	schema := `
DROP TABLE IF EXISTS job_changes CASCADE;
DROP TABLE IF EXISTS applications CASCADE;
DROP TABLE IF EXISTS jobs CASCADE;

CREATE TABLE jobs (
  job_id        BIGINT PRIMARY KEY,
  title         VARCHAR(200) NOT NULL,
  description   TEXT         NOT NULL,
  location      VARCHAR(120) NULL,
  remote        BOOLEAN      NOT NULL DEFAULT FALSE,
  requirements  JSONB        NOT NULL,
  weights       JSONB        NOT NULL,
  top_n         SMALLINT     NOT NULL DEFAULT 10,
  blind_review  BOOLEAN      NOT NULL DEFAULT FALSE,
  status        VARCHAR(10)  NOT NULL DEFAULT 'OPEN',
  version       INT          NOT NULL DEFAULT 1,
  closes_at     TIMESTAMPTZ  NULL,
  created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE applications (
  application_id    VARCHAR(64) PRIMARY KEY,
  job_id            BIGINT       NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
  name              VARCHAR(120) NOT NULL,
  email             VARCHAR(254) NOT NULL,
  phone             VARCHAR(40)  NULL,
  location          VARCHAR(120) NULL,
  cv_text           TEXT         NOT NULL,
  cv_sha256         CHAR(64)     NOT NULL,
  skills            TEXT[]       NOT NULL DEFAULT '{}',
  years_experience  NUMERIC(4,1) NOT NULL DEFAULT 0,
  education         VARCHAR(12)  NOT NULL DEFAULT 'NONE',
  processing_status VARCHAR(8)   NOT NULL DEFAULT 'QUEUED',
  score             NUMERIC(5,2) NULL,
  breakdown         JSONB        NULL,
  matched_skills    TEXT[]       NULL,
  missing_skills    TEXT[]       NULL,
  knocked_out       BOOLEAN      NOT NULL DEFAULT FALSE,
  decision          VARCHAR(12)  NOT NULL DEFAULT 'NEW',
  decision_note     TEXT         NULL,
  scored_version    INT          NULL,
  applied_at        TIMESTAMPTZ  NOT NULL,
  scored_at         TIMESTAMPTZ  NULL,
  UNIQUE (job_id, email)
);

CREATE TABLE job_changes (
  job_id  BIGINT      NOT NULL,
  seq     BIGINT      NOT NULL,
  type    VARCHAR(24) NOT NULL,
  payload JSONB       NOT NULL,
  ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, seq)
);`

	if _, err := db.Exec(ctx, schema); err != nil {
		return err
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		return err
	}

	const jobID int64 = 2001
	reqs := `{"required_skills":[{"name":"python","weight":5,"must_have":true},{"name":"kafka","weight":3,"must_have":false},{"name":"redis","weight":2,"must_have":false}],"nice_to_have_skills":["docker","kubernetes"],"min_years_experience":3,"min_education":"BACHELOR"}`
	weights := `{"skills":0.5,"experience":0.2,"education":0.1,"text_similarity":0.2}`

	_, err := db.Exec(ctx,
		`INSERT INTO jobs (job_id, title, description, location, remote, requirements, weights, top_n, status, version)
		 VALUES ($1, $2, $3, $4, true, $5::jsonb, $6::jsonb, 10, 'OPEN', 1)`,
		jobID, "Senior Backend Engineer", "Build high-throughput event pipelines with Kafka and Redis", "Cairo", reqs, weights,
	)
	if err != nil {
		return err
	}

	rdb.SAdd(ctx, "jobs:ids", "2001")
	rdb.SAdd(ctx, "jobs:open", "2001")
	rdb.HSet(ctx, "job:2001", map[string]any{
		"title": "Senior Backend Engineer", "status": "OPEN", "version": 1,
		"requirements": reqs, "weights": weights, "top_n": 10, "blind_review": "false",
		"change_seq": 0, "received": 20, "scored": 20, "failed": 0,
		"knocked_out": 2, "queued": 0, "shortlisted": 0, "rejected": 0, "hired": 0,
	})
	for _, b := range scoreBuckets {
		rdb.HSet(ctx, "job:2001:hist", b, 0)
	}

	baseTime := time.Now().UTC().Add(-1 * time.Hour)
	allJobSkills := []string{"python", "kafka", "redis", "docker", "kubernetes"}

	for i := 1; i <= 20; i++ {
		appID := fmt.Sprintf("mock-2001-%04d", i)
		name := fmt.Sprintf("Candidate %d", i)
		email := fmt.Sprintf("cand%d@example.com", i)
		knocked := i == 19 || i == 20
		score := math.Round((96.0-float64(i)*3.5)*100) / 100
		if knocked {
			score = 32.0
		}
		skills := []string{"python", "redis"}
		if i <= 5 {
			skills = []string{"python", "kafka", "redis", "docker"}
		} else if knocked {
			skills = []string{"redis"}
		}
		var missing []string
		for _, s := range allJobSkills {
			found := false
			for _, cs := range skills {
				if cs == s {
					found = true
					break
				}
			}
			if !found {
				missing = append(missing, s)
			}
		}

		appliedAt := baseTime.Add(time.Duration(i*10) * time.Second)
		scoredAt := appliedAt.Add(50 * time.Millisecond)
		bd, _ := json.Marshal(map[string]float64{"skills": math.Round(score) / 100, "experience": 1.0, "education": 1.0, "text_similarity": 0.5})
		matchedJSON, _ := json.Marshal(skills)
		missingJSON, _ := json.Marshal(missing)

		_, err := db.Exec(ctx,
			`INSERT INTO applications (
				application_id, job_id, name, email, cv_text, cv_sha256, skills,
				years_experience, education, processing_status, score, breakdown,
				matched_skills, missing_skills, knocked_out, decision, scored_version, applied_at, scored_at
			) VALUES ($1,$2,$3,$4,$5,$6,$7,4,'BACHELOR','SCORED',$8,$9::jsonb,$10,$11,$12,'NEW',1,$13,$14)`,
			appID, jobID, name, email, "CV text for "+name, fmt.Sprintf("%064d", i),
			skills, score, string(bd), skills, missing, knocked, appliedAt, scoredAt,
		)
		if err != nil {
			return err
		}

		rdb.HSet(ctx, "app:"+appID, map[string]any{
			"job_id": jobID, "name": name, "email": email, "score": score,
			"breakdown": string(bd), "matched": string(matchedJSON), "missing": string(missingJSON),
			"knocked_out": strconv.FormatBool(knocked), "decision": "NEW", "scored_version": 1,
			"applied_at": appliedAt.Format(time.RFC3339), "scored_at": scoredAt.Format(time.RFC3339),
		})

		if !knocked {
			composite := float64((10000-int64(math.Round(score*100)))*1_000_000_000 + appliedAt.UnixMilli())
			rdb.ZAdd(ctx, "job:2001:rank", redis.Z{Score: composite, Member: appID})
		}

		bIdx := int(score / 10)
		if bIdx > 9 {
			bIdx = 9
		}
		rdb.HIncrBy(ctx, "job:2001:hist", scoreBuckets[bIdx], 1)
		for _, sk := range skills {
			rdb.HIncrBy(ctx, "job:2001:skills", sk, 1)
		}
	}
	return nil
}

func main() {
	_ = godotenv.Load()
	ctx := context.Background()

	opt, err := redis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		log.Fatal("invalid REDIS_URL:", err)
	}
	opt.PoolSize = 20
	opt.MinIdleConns = 5
	opt.DialTimeout = 3 * time.Second
	opt.ReadTimeout = 2 * time.Second
	opt.WriteTimeout = 2 * time.Second

	rdb := redis.NewClient(opt)
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal("redis connection failed:", err)
	}

	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal("postgres connection failed:", err)
	}
	defer db.Close()

	if len(os.Args) > 1 && os.Args[1] == "seed" {
		if err := seedMockData(ctx, rdb, db); err != nil {
			log.Fatal("seed failed:", err)
		}
		log.Println("Seed completed: job 2001 with 20 applications ready.")
		return
	}

	srv := &Server{rdb: rdb, db: db}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", srv.handleRootRedirect)
	mux.HandleFunc("PATCH /api/v1/applications/{application_id}/decision", withAuth(srv.handleSetDecision))
	mux.HandleFunc("GET /api/v1/jobs/{job_id}/leaderboard", withAuth(srv.handleLeaderboard))
	mux.HandleFunc("GET /api/v1/jobs/{job_id}/changes", withAuth(srv.handleChanges))
	mux.HandleFunc("GET /api/v1/jobs/{job_id}/stream", withAuth(srv.handleStream))
	mux.HandleFunc("GET /api/v1/jobs/{job_id}/stats", withAuth(srv.handleJobStats))
	mux.HandleFunc("GET /api/v1/health", srv.handleHealth)
	// dashboard route will be added in next commit

	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}
	log.Printf("M6 Go server running on http://localhost:%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
}
