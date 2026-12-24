package investigator

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestLiveEvidenceDistinguishesUnpublishedAndExpired(t *testing.T) {
	now := time.Now()
	attempts, pending := 4, "PENDING"
	s := jobSnapshot{observedAt: now, status: "PENDING", requiresDispatch: true,
		outboxStatus: &pending, outboxAttempts: &attempts, outboxError: true}
	got, err := Baseline(s.incident("test"))
	if err != nil || got.Diagnosis != PublishFailure {
		t.Fatalf("pending publish failure: got %+v, %v", got, err)
	}

	expired := now.Add(-time.Second)
	s.status, s.requiresDispatch, s.expiresAt = "PROCESSING", false, &expired
	got, err = Baseline(s.incident("test"))
	if err != nil || got.Diagnosis != ExpiredLease {
		t.Fatalf("expired lease without Kafka dispatch: got %+v, %v", got, err)
	}

	s.status = "COMPLETED"
	got, err = Baseline(s.incident("test"))
	if err != nil || got.Diagnosis != Insufficient {
		t.Fatalf("terminal job with historical expired lease: got %+v, %v", got, err)
	}
}

func TestLiveInputRejectsNonLocalDB(t *testing.T) {
	_, err := loadLiveIncident(context.Background(),
		"postgres://localhost,example.org/fileprocessor", "00000000-0000-4000-8000-000000000101")
	if err == nil || !strings.Contains(err.Error(), "must target") {
		t.Fatalf("expected rejection of hostname, got %v", err)
	}
	_, err = loadLiveIncident(context.Background(),
		"postgres://127.0.0.1,192.0.2.1/fileprocessor", "00000000-0000-4000-8000-000000000101")
	if err == nil || !strings.Contains(err.Error(), "non-loopback fallback") {
		t.Fatalf("expected rejection of remote fallback, got %v", err)
	}
}

func TestManagerFiltersOtherProjects(t *testing.T) {
	got := fileProcessorServices("NAMES IMAGE STATUS\nfileprocessor-kafka apache/kafka Up 2 minutes\nsocial-n8n n8n Up 3 minutes\n")
	if len(got) != 1 || got["fileprocessor-kafka"] != "Up 2 minutes" {
		t.Fatalf("unexpected services: %v", got)
	}
}
