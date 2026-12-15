package handlers

import (
	"fmt"
	"net/http"
)

type RouteHandlers struct {
	CreateJob                 http.Handler
	ListJobs                  http.Handler
	GetJob                    http.Handler
	UpdateJob                 http.Handler
	CloseJob                  http.Handler
	CreateApplication         http.Handler
	UploadApplication         http.Handler
	BatchApplications         http.Handler
	GetApplication            http.Handler
	ListApplications          http.Handler
	UpdateApplicationDecision http.Handler
	GetLeaderboard            http.Handler
	GetJobChanges             http.Handler
	StreamJobChanges          http.Handler
	GetJobStats               http.Handler
	RescoreJob                http.Handler
	DeleteJob                 http.Handler
	Health                    http.Handler
	GlobalStats               http.Handler
}

func NewRouter(h RouteHandlers) (http.Handler, error) {

	required := []struct {
		name    string
		handler http.Handler
	}{
		{"CreateJob", h.CreateJob},
		{"ListJobs", h.ListJobs},
		{"GetJob", h.GetJob},
		{"UpdateJob", h.UpdateJob},
		{"CloseJob", h.CloseJob},
		{"Health", h.Health},
		{"GlobalStats", h.GlobalStats},
	}

	for _, item := range required {
		if item.handler == nil {
			return nil, fmt.Errorf("missing required handler: %s", item.name)
		}
	}

	notImplemented := http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			WriteError(w, http.StatusNotImplemented, "NOT_IMPLEMENTED", "this endpoint is not implemented yet")
		},
	)

	if h.CreateApplication == nil {
		h.CreateApplication = notImplemented
	}
	if h.UploadApplication == nil {
		h.UploadApplication = notImplemented
	}
	if h.BatchApplications == nil {
		h.BatchApplications = notImplemented
	}
	if h.GetApplication == nil {
		h.GetApplication = notImplemented
	}
	if h.ListApplications == nil {
		h.ListApplications = notImplemented
	}
	if h.UpdateApplicationDecision == nil {
		h.UpdateApplicationDecision = notImplemented
	}
	if h.GetLeaderboard == nil {
		h.GetLeaderboard = notImplemented
	}
	if h.GetJobChanges == nil {
		h.GetJobChanges = notImplemented
	}
	if h.StreamJobChanges == nil {
		h.StreamJobChanges = notImplemented
	}
	if h.GetJobStats == nil {
		h.GetJobStats = notImplemented
	}
	if h.RescoreJob == nil {
		h.RescoreJob = notImplemented
	}
	if h.DeleteJob == nil {
		h.DeleteJob = notImplemented
	}

	mux := http.NewServeMux()

	mux.Handle("POST /api/v1/jobs", h.CreateJob)
	mux.Handle("GET /api/v1/jobs", h.ListJobs)
	mux.Handle("GET /api/v1/jobs/{job_id}", h.GetJob)
	mux.Handle("PATCH /api/v1/jobs/{job_id}", h.UpdateJob)
	mux.Handle("POST /api/v1/jobs/{job_id}/close", h.CloseJob)
	mux.Handle("POST /api/v1/jobs/{job_id}/applications", h.CreateApplication)
	mux.Handle("POST /api/v1/jobs/{job_id}/applications/upload", h.UploadApplication)
	mux.Handle("POST /api/v1/jobs/{job_id}/applications/batch", h.BatchApplications)
	mux.Handle("GET /api/v1/applications/{application_id}", h.GetApplication)
	mux.Handle("GET /api/v1/jobs/{job_id}/applications", h.ListApplications)
	mux.Handle("PATCH /api/v1/applications/{application_id}/decision", h.UpdateApplicationDecision)
	mux.Handle("GET /api/v1/jobs/{job_id}/leaderboard", h.GetLeaderboard)
	mux.Handle("GET /api/v1/jobs/{job_id}/changes", h.GetJobChanges)
	mux.Handle("GET /api/v1/jobs/{job_id}/stream", h.StreamJobChanges)
	mux.Handle("GET /api/v1/jobs/{job_id}/stats", h.GetJobStats)
	mux.Handle("POST /api/v1/jobs/{job_id}/rescore", h.RescoreJob)
	mux.Handle("DELETE /api/v1/jobs/{job_id}", h.DeleteJob)
	mux.Handle("GET /api/v1/health", h.Health)
	mux.Handle("GET /api/v1/stats", h.GlobalStats)

	return mux, nil
}
