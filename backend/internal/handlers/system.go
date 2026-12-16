package handlers

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type dependencyPinger interface{ Ping(context.Context) error }

func NewHealthHandler(db *pgxpool.Pool, redis dependencyPinger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if db == nil || db.Ping(ctx) != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "database is unreachable")
			return
		}
		if redis != nil && redis.Ping(ctx) != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "redis is unreachable")
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"status": "ok", "time": time.Now().UTC().Format(time.RFC3339Nano)})
	})
}

func NewGlobalStatsHandler(db *pgxpool.Pool, startedAt time.Time) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var received, scored, failed, rejected, jobs int64
		err := db.QueryRow(ctx, `
			SELECT COUNT(*),
			       COUNT(*) FILTER (WHERE processing_status = 'SCORED'),
			       COUNT(*) FILTER (WHERE processing_status = 'FAILED'),
			       COUNT(*) FILTER (WHERE decision = 'REJECTED')
			FROM applications
		`).Scan(&received, &scored, &failed, &rejected)
		if err == nil {
			err = db.QueryRow(ctx, `SELECT COUNT(*) FROM jobs`).Scan(&jobs)
		}
		if err != nil {
			WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to fetch global stats")
			return
		}
		lag := received - scored - failed
		if lag < 0 {
			lag = 0
		}
		uptime := time.Since(startedAt).Seconds()
		WriteJSON(w, http.StatusOK, map[string]any{
			"applications_received":  received,
			"applications_scored":    scored,
			"applications_duplicate": 0,
			"applications_rejected":  rejected,
			"applications_failed":    failed,
			"queue_lag":              lag,
			"applications_per_sec":   0,
			"scored_per_sec":         0,
			"requests":               0,
			"jobs":                   jobs,
			"sse_clients":            0,
			"uptime_sec":             uptime,
		})
	})
}
