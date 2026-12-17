package tests

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

func TestPostgresApplicationRepositoryIntegration(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool, err := postgresdb.NewPool(ctx)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	jobRepo := repositories.NewPostgresJobRepository(pool)
	appRepo := repositories.NewPostgresApplicationRepository(pool)

	baseID := time.Now().UnixNano()
	jobID := baseID
	expiredJobID := baseID + 1

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM job_changes WHERE job_id IN ($1, $2)`,
			jobID,
			expiredJobID,
		)

		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM jobs WHERE job_id IN ($1, $2)`,
			jobID,
			expiredJobID,
		)
	})

	requirements := models.JobRequirements{
		RequiredSkills: []models.SkillRequirement{
			{Name: "go", Weight: 5, MustHave: true},
			{Name: "docker", Weight: 3, MustHave: false},
		},
		NiceToHaveSkills:   []string{"postgresql"},
		MinYearsExperience: 2,
		MinEducation:       models.EducationBachelor,
	}

	weights := models.ScoringWeights{
		Skills:         0.4,
		Experience:     0.3,
		Education:      0.2,
		TextSimilarity: 0.1,
	}

	job := &models.Job{
		JobID:        jobID,
		Title:        "Application Integration Test",
		Description:  "Go backend developer",
		Requirements: requirements,
		Weights:      weights,
	}

	if err := jobRepo.Create(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	past := time.Now().UTC().Add(-1 * time.Hour)

	expiredJob := &models.Job{
		JobID:        expiredJobID,
		Title:        "Expired Application Test",
		Description:  "Expired job",
		Requirements: requirements,
		Weights:      weights,
		ClosesAt:     &past,
	}

	if err := jobRepo.Create(ctx, expiredJob); err != nil {
		t.Fatalf("create expired job: %v", err)
	}

	appliedAt1 := time.Now().UTC().Add(-3 * time.Hour)
	appliedAt2 := time.Now().UTC().Add(-2 * time.Hour)
	appliedAt3 := time.Now().UTC().Add(-1 * time.Hour)

	app1 := newIntegrationApplication(
		fmt.Sprintf("app-%d-1", baseID),
		jobID,
		fmt.Sprintf("Candidate1-%d@Example.com", baseID),
		"Candidate One",
		[]string{"go", "docker"},
		appliedAt1,
	)

	app2 := newIntegrationApplication(
		fmt.Sprintf("app-%d-2", baseID),
		jobID,
		fmt.Sprintf("candidate2-%d@example.com", baseID),
		"Candidate Two",
		[]string{"go"},
		appliedAt2,
	)

	app3 := newIntegrationApplication(
		fmt.Sprintf("app-%d-3", baseID),
		jobID,
		fmt.Sprintf("candidate3-%d@example.com", baseID),
		"Candidate Three",
		[]string{"python"},
		appliedAt3,
	)

	if err := appRepo.Create(ctx, app1); err != nil {
		t.Fatalf("create app1: %v", err)
	}
	replayOfApp1 := app1.Clone()
	replayOfApp1.Email = "not-an-email"
	replayOfApp1.CVText = ""
	if err := appRepo.Create(ctx, replayOfApp1); !errors.Is(err, repositories.ErrApplicationReplay) {
		t.Errorf("same application_id should be an idempotent replay even if retry payload changed, got %v", err)
	}

	if app1.Email != fmt.Sprintf("candidate1-%d@example.com", baseID) {
		t.Errorf("expected normalized email, got %q", app1.Email)
	}

	if app1.ProcessingStatus != models.ProcessingStatusQueued {
		t.Errorf("expected QUEUED, got %q", app1.ProcessingStatus)
	}
	if app1.JobVersion != 1 {
		t.Errorf("expected initial job_version 1, got %d", app1.JobVersion)
	}
	if len(app1.CVSHA256) != 64 {
		t.Errorf("expected server-generated CV SHA-256, got %q", app1.CVSHA256)
	}

	if app1.Decision != models.DecisionNew {
		t.Errorf("expected NEW decision, got %q", app1.Decision)
	}

	if app1.Score != nil {
		t.Errorf("expected nil score for new application, got %v", *app1.Score)
	}

	if err := appRepo.Create(ctx, app2); err != nil {
		t.Fatalf("create app2: %v", err)
	}

	if err := appRepo.Create(ctx, app3); err != nil {
		t.Fatalf("create app3: %v", err)
	}

	duplicate := newIntegrationApplication(
		fmt.Sprintf("app-%d-duplicate", baseID),
		jobID,
		fmt.Sprintf("CANDIDATE1-%d@EXAMPLE.COM", baseID),
		"Duplicate Candidate",
		[]string{"go"},
		time.Now().UTC(),
	)

	err = appRepo.Create(ctx, duplicate)
	if !errors.Is(err, repositories.ErrDuplicateApplication) {
		t.Errorf(
			"expected ErrDuplicateApplication for a different ID using the same email, got %v",
			err,
		)
	}

	expiredApplication := newIntegrationApplication(
		fmt.Sprintf("app-%d-expired", baseID),
		expiredJobID,
		fmt.Sprintf("expired-%d@example.com", baseID),
		"Expired Candidate",
		[]string{"go"},
		time.Now().UTC(),
	)

	expiredApplication.ProcessingStatus = models.ProcessingStatusFailed
	expiredApplication.Decision = models.DecisionHired
	originalEmail := expiredApplication.Email
	originalStatus := expiredApplication.ProcessingStatus
	originalDecision := expiredApplication.Decision

	err = appRepo.Create(ctx, expiredApplication)
	if !errors.Is(err, repositories.ErrJobClosed) {
		t.Errorf("expected ErrJobClosed, got %v", err)
	}

	if expiredApplication.Email != originalEmail {
		t.Error("Create mutated email after failed transaction")
	}

	if expiredApplication.ProcessingStatus != originalStatus {
		t.Error("Create mutated processing status after failed transaction")
	}

	if expiredApplication.Decision != originalDecision {
		t.Error("Create mutated decision after failed transaction")
	}

	fetched, err := appRepo.GetByID(ctx, app1.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}

	if fetched.ApplicationID != app1.ApplicationID {
		t.Errorf("wrong application ID: %q", fetched.ApplicationID)
	}

	if fetched.Email != app1.Email {
		t.Errorf("wrong email: expected %q, got %q", app1.Email, fetched.Email)
	}

	if len(fetched.Skills) != 2 {
		t.Errorf("expected 2 skills, got %d", len(fetched.Skills))
	}

	_, err = appRepo.GetByID(ctx, fmt.Sprintf("missing-%d", baseID))
	if !errors.Is(err, repositories.ErrApplicationNotFound) {
		t.Errorf("expected ErrApplicationNotFound, got %v", err)
	}

	applications, total, err := appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:  jobID,
			Skills: []string{"go", "docker"},
			Limit:  50,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob skills filter: %v", err)
	}

	if total != 1 {
		t.Errorf("expected 1 application matching both skills, got %d", total)
	}

	if len(applications) != 1 ||
		applications[0].ApplicationID != app1.ApplicationID {
		t.Error("skills AND filter returned unexpected applications")
	}

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID: jobID,
			Q:     "CANDIDATE TWO",
			Limit: 50,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob search: %v", err)
	}

	if total != 1 || len(applications) != 1 {
		t.Errorf("expected 1 search result, got total=%d len=%d", total, len(applications))
	}

	if _, err := pool.Exec(ctx, `UPDATE jobs SET version = 2 WHERE job_id = $1`, jobID); err != nil {
		t.Fatalf("set job version to 2: %v", err)
	}

	version2 := int32(2)

	score1 := 82.5
	score2 := 82.5
	score3 := 90.0

	breakdown := &models.ScoreBreakdown{
		Skills:         90,
		Experience:     80,
		Education:      70,
		TextSimilarity: 85,
	}

	scoredAt := time.Now().UTC()
	// A stale worker result must not score an unscored application.
	version1ForUnscored := int32(1)
	staleUnscoredScore := 55.0
	if err := appRepo.BatchUpdateScores(ctx, []*models.Application{{
		ApplicationID: app2.ApplicationID,
		JobID:         jobID,
		Score:         &staleUnscoredScore,
		ScoredVersion: &version1ForUnscored,
	}}); err != nil {
		t.Fatalf("BatchUpdateScores stale result for unscored application: %v", err)
	}
	fetchedUnscored, err := appRepo.GetByID(ctx, app2.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after stale result: %v", err)
	}
	if fetchedUnscored.Score != nil {
		t.Errorf("stale worker scored an unscored application: got %v", *fetchedUnscored.Score)
	}
	if fetchedUnscored.ScoredVersion != nil {
		t.Errorf("stale worker set scored_version on an unscored application: got %v", *fetchedUnscored.ScoredVersion)
	}
	if fetchedUnscored.ProcessingStatus != models.ProcessingStatusQueued {
		t.Errorf("expected QUEUED after stale result, got %q", fetchedUnscored.ProcessingStatus)
	}

	app1Result := &models.Application{
		ApplicationID: app1.ApplicationID,
		JobID:         jobID,
		Score:         &score1,
		Breakdown:     breakdown,
		MatchedSkills: []string{"go", "docker"},
		MissingSkills: []string{"postgresql"},
		KnockedOut:    false,
		ScoredVersion: &version2,
		ScoredAt:      &scoredAt,
	}

	app2Result := &models.Application{
		ApplicationID: app2.ApplicationID,
		JobID:         jobID,
		Score:         &score2,
		MatchedSkills: []string{"go"},
		MissingSkills: []string{"docker"},
		KnockedOut:    false,
		ScoredVersion: &version2,
		ScoredAt:      &scoredAt,
	}

	app3Result := &models.Application{
		ApplicationID: app3.ApplicationID,
		JobID:         jobID,
		Score:         &score3,
		MatchedSkills: []string{"python"},
		ScoredVersion: &version2,
		ScoredAt:      &scoredAt,
	}

	if err := appRepo.BatchUpdateScores(
		ctx,
		[]*models.Application{app1Result, app2Result, app3Result},
	); err != nil {
		t.Fatalf("BatchUpdateScores: %v", err)
	}

	fetched, err = appRepo.GetByID(ctx, app1.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after scoring: %v", err)
	}

	if fetched.Score == nil || *fetched.Score != score1 {
		t.Errorf("expected score %.2f, got %v", score1, fetched.Score)
	}

	if fetched.ProcessingStatus != models.ProcessingStatusScored {
		t.Errorf("expected SCORED, got %q", fetched.ProcessingStatus)
	}

	if fetched.ScoredVersion == nil || *fetched.ScoredVersion != version2 {
		t.Errorf("expected scored_version 2, got %v", fetched.ScoredVersion)
	}

	if fetched.Breakdown == nil {
		t.Error("expected score breakdown to be persisted")
	}

	version1 := int32(1)
	staleScore := 10.0

	staleResult := &models.Application{
		ApplicationID: app1.ApplicationID,
		JobID:         jobID,
		Score:         &staleScore,
		ScoredVersion: &version1,
	}

	if err := appRepo.BatchUpdateScores(
		ctx,
		[]*models.Application{staleResult},
	); err != nil {
		t.Fatalf("BatchUpdateScores stale result: %v", err)
	}

	fetched, err = appRepo.GetByID(ctx, app1.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after stale update: %v", err)
	}

	if fetched.Score == nil || *fetched.Score != score1 {
		t.Errorf("stale worker overwrote score: got %v", fetched.Score)
	}

	if fetched.ScoredVersion == nil || *fetched.ScoredVersion != version2 {
		t.Errorf("stale worker overwrote version: got %v", fetched.ScoredVersion)
	}

	equalVersionScore := 84.0
	equalVersionResult := &models.Application{
		ApplicationID: app1.ApplicationID,
		JobID:         jobID,
		Score:         &equalVersionScore,
		ScoredVersion: &version2,
	}

	if err := appRepo.BatchUpdateScores(
		ctx,
		[]*models.Application{equalVersionResult},
	); err != nil {
		t.Fatalf("BatchUpdateScores equal version: %v", err)
	}

	fetched, err = appRepo.GetByID(ctx, app1.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after equal version update: %v", err)
	}

	if fetched.Score == nil || *fetched.Score != equalVersionScore {
		t.Errorf("expected equal version update to be accepted, got %v", fetched.Score)
	}

	ranked, total, err := appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID: jobID,
			Limit: 50,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob ranking: %v", err)
	}

	if total != 3 {
		t.Errorf("expected 3 applications, got %d", total)
	}

	if len(ranked) != 3 {
		t.Fatalf("expected 3 ranked applications, got %d", len(ranked))
	}

	if ranked[0].ApplicationID != app3.ApplicationID {
		t.Errorf(
			"expected highest score first (%s), got %s",
			app3.ApplicationID,
			ranked[0].ApplicationID,
		)
	}

	if ranked[1].ApplicationID != app1.ApplicationID {
		t.Errorf("expected older application first in tie, got %s", ranked[1].ApplicationID)
	}

	if ranked[2].ApplicationID != app2.ApplicationID {
		t.Errorf("expected app2 third, got %s", ranked[2].ApplicationID)
	}

	failedApp := &models.Application{
		JobID:  jobID,
		Name:   "Unreadable CV Candidate",
		Email:  fmt.Sprintf("FAILED-%d@Example.com", baseID),
		CVText: "",
	}
	if err := appRepo.CreateUnreadableUpload(ctx, failedApp); err != nil {
		t.Fatalf("create unreadable upload for FAILED transition: %v", err)
	}
	if failedApp.ApplicationID == "" || len(failedApp.CVSHA256) != 64 || failedApp.AppliedAt.IsZero() {
		t.Fatalf("Create did not generate the optional contract fields: id=%q hash=%q applied_at=%v", failedApp.ApplicationID, failedApp.CVSHA256, failedApp.AppliedAt)
	}
	if failedApp.Email != strings.ToLower(failedApp.Email) {
		t.Fatalf("Create did not normalize email: %q", failedApp.Email)
	}
	if err := appRepo.MarkFailed(ctx, failedApp.ApplicationID); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}
	failedRecord, err := appRepo.GetByID(ctx, failedApp.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after MarkFailed: %v", err)
	}
	if failedRecord.ProcessingStatus != models.ProcessingStatusFailed || failedRecord.Score != nil {
		t.Fatalf("expected FAILED application with no score, got status=%q score=%v", failedRecord.ProcessingStatus, failedRecord.Score)
	}
	lateScore := 99.0
	if err := appRepo.BatchUpdateScores(ctx, []*models.Application{{
		ApplicationID: failedApp.ApplicationID,
		JobID:         jobID,
		Score:         &lateScore,
		ScoredVersion: &version2,
	}}); err != nil {
		t.Fatalf("BatchUpdateScores for failed application: %v", err)
	}
	failedRecord, err = appRepo.GetByID(ctx, failedApp.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after late score: %v", err)
	}
	if failedRecord.ProcessingStatus != models.ProcessingStatusFailed || failedRecord.Score != nil {
		t.Fatalf("late score overwrote FAILED state: status=%q score=%v", failedRecord.ProcessingStatus, failedRecord.Score)
	}
	if err := appRepo.MarkFailed(ctx, fmt.Sprintf("missing-failed-%d", baseID)); !errors.Is(err, repositories.ErrApplicationNotFound) {
		t.Errorf("MarkFailed for missing application: expected ErrApplicationNotFound, got %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM applications WHERE application_id = $1`, failedApp.ApplicationID); err != nil {
		t.Fatalf("delete temporary failed application: %v", err)
	}

	_, err = pool.Exec(
		ctx,
		`UPDATE applications
		 SET processing_status = 'FAILED'
		 WHERE application_id = $1`,
		app3.ApplicationID,
	)
	if err != nil {
		t.Fatalf("mark app3 as FAILED: %v", err)
	}

	rescoringApps, err := appRepo.ListForRescoring(ctx, jobID, 500, 0)
	if err != nil {
		t.Fatalf("ListForRescoring: %v", err)
	}

	if len(rescoringApps) != 2 {
		t.Errorf("expected 2 applications for rescoring, got %d", len(rescoringApps))
	}

	for _, app := range rescoringApps {
		if app.ProcessingStatus == models.ProcessingStatusFailed {
			t.Errorf("FAILED application %s was included in rescoring", app.ApplicationID)
		}
	}

	note := "Strong technical interview"

	if err := appRepo.UpdateDecision(
		ctx,
		app1.ApplicationID,
		models.DecisionShortlisted,
		&note,
	); err != nil {
		t.Fatalf("UpdateDecision: %v", err)
	}

	fetched, err = appRepo.GetByID(ctx, app1.ApplicationID)
	if err != nil {
		t.Fatalf("GetByID after decision update: %v", err)
	}

	if fetched.Decision != models.DecisionShortlisted {
		t.Errorf("expected SHORTLISTED, got %q", fetched.Decision)
	}

	if fetched.DecisionNote == nil || *fetched.DecisionNote != note {
		t.Errorf("decision note was not persisted correctly")
	}

	if fetched.Score == nil || *fetched.Score != equalVersionScore {
		t.Errorf("decision update changed score: got %v", fetched.Score)
	}

	if err := appRepo.UpdateDecision(
		ctx,
		app1.ApplicationID,
		models.ApplicationDecision("INVALID"),
		nil,
	); !errors.Is(err, repositories.ErrInvalidInput) {
		t.Errorf("expected ErrInvalidInput, got %v", err)
	}

	if err := appRepo.UpdateDecision(
		ctx,
		fmt.Sprintf("missing-%d", baseID),
		models.DecisionRejected,
		nil,
	); !errors.Is(err, repositories.ErrApplicationNotFound) {
		t.Errorf("expected ErrApplicationNotFound, got %v", err)
	}

	if err := appRepo.BatchUpdateScores(ctx, nil); err != nil {
		t.Errorf("empty BatchUpdateScores should succeed, got %v", err)
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO applications (
			application_id, job_id, name, email, cv_text, cv_sha256,
			skills, years_experience, education, processing_status,
			decision, applied_at
		)
		SELECT
			'app-bulk-' || $2::text || '-' || n::text,
			$1, 'Bulk Candidate ' || n::text,
			'bulk-' || $2::text || '-' || n::text || '@example.com',
			'CV text', repeat('a', 64), ARRAY['go']::text[], 3,
			'BACHELOR', 'QUEUED', 'NEW', NOW() + n * INTERVAL '1 microsecond'
		FROM generate_series(1, 501) AS n
	`, jobID, fmt.Sprintf("%d", baseID)); err != nil {
		t.Fatalf("insert bulk score fixtures: %v", err)
	}

	bulkResults := make([]*models.Application, 501)
	bulkScore := 75.0
	bulkVersion := int32(2)
	for i := range bulkResults {
		bulkResults[i] = &models.Application{
			ApplicationID: fmt.Sprintf("app-bulk-%d-%d", baseID, i+1),
			JobID:         jobID,
			Score:         &bulkScore,
			ScoredVersion: &bulkVersion,
		}
	}
	if err := appRepo.BatchUpdateScores(ctx, bulkResults); err != nil {
		t.Fatalf("BatchUpdateScores across multiple chunks: %v", err)
	}
	var bulkScored int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM applications
		WHERE job_id = $1 AND application_id LIKE $2 AND processing_status = 'SCORED'
	`, jobID, fmt.Sprintf("app-bulk-%d-%%", baseID)).Scan(&bulkScored); err != nil {
		t.Fatalf("count bulk-scored applications: %v", err)
	}
	if bulkScored != 501 {
		t.Fatalf("expected 501 bulk-scored applications, got %d", bulkScored)
	}

	if _, err := pool.Exec(ctx, `
		DELETE FROM applications
		WHERE job_id = $1 AND application_id LIKE $2
	`, jobID, fmt.Sprintf("app-bulk-%d-%%", baseID)); err != nil {
		t.Fatalf("delete bulk score fixtures: %v", err)
	}

	shortlisted := models.DecisionShortlisted
	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:    jobID,
			Decision: &shortlisted,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob decision filter: %v", err)
	}

	if total != 1 || len(applications) != 1 ||
		applications[0].ApplicationID != app1.ApplicationID {
		t.Errorf("decision filter returned unexpected results: total=%d len=%d", total, len(applications))
	}

	failed := models.ProcessingStatusFailed
	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:            jobID,
			ProcessingStatus: &failed,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob processing status filter: %v", err)
	}

	if total != 1 || len(applications) != 1 ||
		applications[0].ApplicationID != app3.ApplicationID {
		t.Errorf("processing status filter returned unexpected results")
	}

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:    jobID,
			MinScore: 84,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob minimum score filter: %v", err)
	}

	if total != 2 || len(applications) != 2 {
		t.Errorf("expected 2 applications with score >= 84, got total=%d len=%d", total, len(applications))
	}

	_, err = pool.Exec(
		ctx,
		`UPDATE applications SET knocked_out = TRUE WHERE application_id = $1`,
		app3.ApplicationID,
	)
	if err != nil {
		t.Fatalf("mark app3 as knocked out: %v", err)
	}

	knockedOut := true

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:      jobID,
			KnockedOut: &knockedOut,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob knocked out filter: %v", err)
	}

	if total != 1 || len(applications) != 1 ||
		applications[0].ApplicationID != app3.ApplicationID {
		t.Errorf("knocked_out=true filter returned unexpected results")
	}

	notKnockedOut := false

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:      jobID,
			KnockedOut: &notKnockedOut,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob not knocked out filter: %v", err)
	}

	if total != 2 || len(applications) != 2 {
		t.Errorf("expected 2 applications with knocked_out=false, got %d", total)
	}

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID: jobID,
			Sort:  "applied_at",
		},
	)
	if err != nil {
		t.Fatalf("ListByJob applied_at sorting: %v", err)
	}

	if total != 3 || len(applications) != 3 {
		t.Fatalf("expected 3 applications, got total=%d len=%d", total, len(applications))
	}

	if applications[0].ApplicationID != app3.ApplicationID ||
		applications[1].ApplicationID != app2.ApplicationID ||
		applications[2].ApplicationID != app1.ApplicationID {
		t.Errorf("applied_at DESC returned unexpected order")
	}

	applications, _, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID: jobID,
			Sort:  "name",
		},
	)
	if err != nil {
		t.Fatalf("ListByJob name sorting: %v", err)
	}

	if len(applications) != 3 ||
		applications[0].ApplicationID != app1.ApplicationID ||
		applications[1].ApplicationID != app3.ApplicationID ||
		applications[2].ApplicationID != app2.ApplicationID {
		t.Errorf("name ASC returned unexpected order")
	}

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID:  jobID,
			Limit:  1,
			Offset: 1,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob pagination: %v", err)
	}

	if total != 3 {
		t.Errorf("expected total=3 before pagination, got %d", total)
	}

	if len(applications) != 1 {
		t.Fatalf("expected 1 paginated application, got %d", len(applications))
	}

	applications, total, err = appRepo.ListByJob(
		ctx, repositories.ApplicationFilter{
			JobID: jobID,
		},
	)
	if err != nil {
		t.Fatalf("ListByJob default pagination: %v", err)
	}

	if total != 3 || len(applications) != 3 {
		t.Errorf("default pagination returned unexpected results")
	}

	invalidFilters := []repositories.ApplicationFilter{
		{JobID: jobID, Limit: 501},
		{JobID: jobID, Limit: -1},
		{JobID: jobID, Offset: -1},
		{JobID: jobID, MinScore: -1},
		{JobID: jobID, MinScore: 101},
		{JobID: jobID, Sort: "invalid"},
		{JobID: jobID, Skills: []string{"go", ""}},
		{JobID: jobID, Decision: func() *models.ApplicationDecision {
			v := models.ApplicationDecision("INVALID")
			return &v
		}()},
	}

	for i, filter := range invalidFilters {
		_, _, err := appRepo.ListByJob(ctx, filter)
		if !errors.Is(err, repositories.ErrInvalidInput) {
			t.Errorf("invalid filter %d: expected ErrInvalidInput, got %v", i, err)
		}
	}

}

func newIntegrationApplication(id string, jobID int64, email string, name string, skills []string, appliedAt time.Time) *models.Application {
	return &models.Application{
		ApplicationID:    id,
		JobID:            jobID,
		Name:             name,
		Email:            email,
		CVText:           "Go backend developer with PostgreSQL experience",
		CVSHA256:         "0123456789012345678901234567890123456789012345678901234567890123",
		Skills:           skills,
		YearsExperience:  3,
		Education:        models.EducationBachelor,
		ProcessingStatus: models.ProcessingStatusQueued,
		Decision:         models.DecisionNew,
		AppliedAt:        appliedAt,
	}
}
