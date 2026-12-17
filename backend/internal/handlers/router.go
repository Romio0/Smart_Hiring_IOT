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
		{"DeleteJob", h.DeleteJob},
		{"CreateApplication", h.CreateApplication},
		{"UploadApplication", h.UploadApplication},
		{"BatchApplications", h.BatchApplications},
		{"GetApplication", h.GetApplication},
		{"ListApplications", h.ListApplications},
		{"UpdateApplicationDecision", h.UpdateApplicationDecision},
		{"GetLeaderboard", h.GetLeaderboard},
		{"GetJobChanges", h.GetJobChanges},
		{"StreamJobChanges", h.StreamJobChanges},
		{"GetJobStats", h.GetJobStats},
		{"RescoreJob", h.RescoreJob},
		{"Health", h.Health},
		{"GlobalStats", h.GlobalStats},
	}

	for _, item := range required {
		if item.handler == nil {
			return nil, fmt.Errorf(
				"missing required handler: %s", item.name,
			)
		}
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
