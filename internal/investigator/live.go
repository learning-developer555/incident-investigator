package investigator

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/learning-developer555/incident-investigator/engine"
)

var jobUUID = regexp.MustCompile(`^[[:xdigit:]]{8}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{12}$`)

// This query deliberately excludes filenames, payloads, raw errors, and lease tokens.
const snapshotSQL = `
SELECT now(), j.created_at, j.updated_at, j.status, j.processed_records, j.failed_records,
       j.requires_kafka_dispatch, j.dispatched_at, j.attempt_count, j.heartbeat_at,
       j.lease_expires_at, j.completed_at, o.status, o.attempt_count, o.next_retry_at,
       coalesce(o.last_error <> '', false)
FROM jobs j
LEFT JOIN outbox_events o ON o.job_id = j.id AND o.event_type = 'file.uploaded'
WHERE j.id = $1::uuid`

type jobSnapshot struct {
	observedAt, createdAt, updatedAt     time.Time
	status                               string
	processed, failed                    int64
	requiresDispatch                     bool
	dispatchedAt, heartbeatAt, expiresAt *time.Time
	completedAt, outboxRetry             *time.Time
	workerAttempts                       int
	outboxStatus                         *string
	outboxAttempts                       *int
	outboxError                          bool
}

func loadLiveIncident(ctx context.Context, databaseURL, id string) (Incident, error) {
	if !jobUUID.MatchString(id) {
		return Incident{}, fmt.Errorf("job ID must be a UUID")
	}
	if strings.TrimSpace(databaseURL) == "" {
		return Incident{}, fmt.Errorf("INCIDENT_DATABASE_URL is required in live mode")
	}
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return Incident{}, fmt.Errorf("invalid INCIDENT_DATABASE_URL")
	}
	// Use the explicitly configured TCP loopback database only.
	isLoopback := func(host string) bool { return host == "127.0.0.1" || host == "::1" }
	if !isLoopback(cfg.Host) {
		return Incident{}, fmt.Errorf("INCIDENT_DATABASE_URL must target 127.0.0.1 or ::1")
	}
	for _, fallback := range cfg.Fallbacks {
		if !isLoopback(fallback.Host) {
			return Incident{}, fmt.Errorf("INCIDENT_DATABASE_URL contains a non-loopback fallback")
		}
	}
	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(dbCtx, cfg)
	if err != nil {
		return Incident{}, fmt.Errorf("could not connect to the local file processor database")
	}
	defer conn.Close(context.Background())
	tx, err := conn.BeginTx(dbCtx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return Incident{}, fmt.Errorf("could not start a read-only database transaction")
	}
	defer tx.Rollback(dbCtx)
	var s jobSnapshot
	err = tx.QueryRow(dbCtx, snapshotSQL, id).Scan(
		&s.observedAt, &s.createdAt, &s.updatedAt, &s.status, &s.processed, &s.failed,
		&s.requiresDispatch, &s.dispatchedAt, &s.workerAttempts, &s.heartbeatAt, &s.expiresAt,
		&s.completedAt, &s.outboxStatus, &s.outboxAttempts, &s.outboxRetry, &s.outboxError)
	if errors.Is(err, pgx.ErrNoRows) {
		return Incident{}, fmt.Errorf("job %s was not found", id)
	}
	if err != nil {
		return Incident{}, fmt.Errorf("could not read the job snapshot; check database access and the file processor migrations")
	}
	return s.incident(strings.ToLower(id)), nil
}

func (s jobSnapshot) incident(id string) Incident {
	dispatch := "absent"
	switch {
	case s.dispatchedAt != nil:
		dispatch = "recorded"
	case !s.requiresDispatch:
		dispatch = "not_required"
	}

	outbox := "missing"
	if s.outboxStatus != nil {
		outbox = strings.ToLower(*s.outboxStatus)
		// A pending event with a failed attempt shows a publish failure.
		// A claimed event can still be in flight.
		if outbox == "pending" && s.outboxError && s.outboxAttempts != nil && *s.outboxAttempts > 0 {
			outbox = "publish_failed"
		}
	}

	lease := "unclaimed"
	if s.status == "PROCESSING" {
		switch {
		case s.expiresAt == nil:
			lease = "unknown"
		case !s.expiresAt.After(s.observedAt):
			lease = "expired"
		default:
			lease = "active"
		}
	}
	return Incident{ID: id, Alert: "Investigate the reported stalled file upload.", Evidence: map[Tool]Evidence{
		Timeline: {id + ":job", strings.ToLower(s.status), map[string]any{
			"observed_at": s.observedAt.UTC(), "created_at": s.createdAt.UTC(), "updated_at": s.updatedAt.UTC(),
			"processed_records": s.processed, "failed_records": s.failed, "completed_at": s.completedAt,
		}},
		Outbox: {id + ":outbox", outbox, map[string]any{
			"attempt_count": s.outboxAttempts, "last_error_present": s.outboxError, "next_retry_at": s.outboxRetry,
		}},
		Dispatch: {id + ":dispatch", dispatch, map[string]any{
			"required": s.requiresDispatch, "dispatched_at": s.dispatchedAt,
		}},
		Lease: {id + ":worker", lease, map[string]any{
			"attempt_count": s.workerAttempts, "heartbeat_at": s.heartbeatAt, "expires_at": s.expiresAt,
		}},
	}}
}

type FileProcessor struct {
	DatabaseURL string
}

func (f FileProcessor) Snapshot(ctx context.Context, id string) (map[string]engine.Evidence, error) {
	incident, err := loadLiveIncident(ctx, f.DatabaseURL, id)
	if err != nil {
		return nil, err
	}
	return engineSnapshot(incident), nil
}

func engineSnapshot(incident Incident) map[string]engine.Evidence {
	snapshot := make(map[string]engine.Evidence, len(incident.Evidence))
	for tool, evidence := range incident.Evidence {
		snapshot[string(tool)] = engine.Evidence(evidence)
	}
	return snapshot
}
