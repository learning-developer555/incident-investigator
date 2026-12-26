package renderqueue

import (
	"context"
	"testing"

	"github.com/learning-developer555/incident-investigator/engine"
)

type sourceStub map[string]engine.Evidence

func (s sourceStub) Snapshot(context.Context, string) (map[string]engine.Evidence, error) {
	return s, nil
}

func TestRunbookUsesRenderEvidence(t *testing.T) {
	for _, tc := range []struct {
		queue, renderer, artifact string
		want                      string
		calls                     int
	}{
		{"dispatched", "succeeded", "missing", "render_artifact_missing", 3},
		{"dispatched", "succeeded", "present", "job_finished", 3},
		{"dispatched", "succeeded", "unknown", "insufficient_evidence", 3},
		{"dispatched", "failed", "unknown", "renderer_failed", 2},
		{"dispatched", "running", "missing", "insufficient_evidence", 2},
		{"unknown", "failed", "missing", "insufficient_evidence", 1},
	} {
		t.Run(tc.queue+"/"+tc.renderer+"/"+tc.artifact, func(t *testing.T) {
			source := sourceStub{
				"queue":    {ID: "job:queue", State: tc.queue},
				"renderer": {ID: "job:renderer", State: tc.renderer},
				"artifact": {ID: "job:artifact", State: tc.artifact},
			}
			got, err := engine.Investigate(t.Context(), source, Runbook, "job")
			if err != nil || got.Diagnosis != tc.want || len(got.Trace) != tc.calls || len(got.Citations) != tc.calls {
				t.Fatalf("unexpected report %+v, %v", got, err)
			}
		})
	}
}
