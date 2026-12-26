package investigator

import (
	"context"
	"slices"
	"testing"

	"github.com/learning-developer555/incident-investigator/engine"
)

func TestReplayBaseline(t *testing.T) {
	incidents, err := Load("../../testdata/incidents.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, incident := range incidents {
		t.Run(incident.ID, func(t *testing.T) {
			got, err := Baseline(incident)
			if err != nil {
				t.Fatal(err)
			}
			if got.Diagnosis != incident.Expected.Diagnosis || len(got.Trace) != len(tools) {
				t.Fatalf("unexpected outcome: %+v", got)
			}
			for _, id := range incident.Expected.Citations {
				if !slices.Contains(got.Citations, id) {
					t.Errorf("missing citation %q", id)
				}
			}
		})
	}
}

func TestPolicyBaseline(t *testing.T) {
	incidents, err := Load("../../testdata/incidents.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, incident := range incidents {
		t.Run(incident.ID, func(t *testing.T) {
			got, err := PolicyBaseline(incident)
			if err != nil {
				t.Fatal(err)
			}
			if got.Diagnosis != incident.Expected.Diagnosis || len(got.Trace) != 3 {
				t.Fatalf("unexpected finding or tool count: %+v", got)
			}
			for _, id := range incident.Expected.Citations {
				if !slices.Contains(got.Citations, id) {
					t.Errorf("missing citation %q", id)
				}
			}
		})
	}
}

type replaySource map[string]engine.Evidence

func (s replaySource) Snapshot(context.Context, string) (map[string]engine.Evidence, error) {
	return s, nil
}

func TestLiveFileProcessorRunbookOnReplays(t *testing.T) {
	incidents, err := Load("../../testdata/incidents.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, incident := range incidents {
		t.Run(incident.ID, func(t *testing.T) {
			got, err := engine.Investigate(t.Context(), replaySource(engineSnapshot(incident)), FileProcessorRunbook, incident.ID)
			if err != nil || got.Diagnosis != string(incident.Expected.Diagnosis) || len(got.Trace) != 3 {
				t.Fatalf("unexpected report %+v, %v", got, err)
			}
			for _, id := range incident.Expected.Citations {
				if !slices.Contains(got.Citations, id) {
					t.Errorf("missing citation %q", id)
				}
			}
		})
	}
}

func TestRejectUnsupportedFinding(t *testing.T) {
	calls := []Call{
		{Outbox, Evidence{ID: "a", State: "publish_failed"}},
		{Dispatch, Evidence{ID: "b", State: "unknown"}},
	}
	for _, citations := range [][]string{{"a", "wrong-job"}, {"a"}, {"a", "b"}} {
		if _, err := result(Finding{PublishFailure, citations}, calls); err == nil {
			t.Errorf("accepted unsupported finding with citations %v", citations)
		}
	}
}

func TestDispatchDeterminesOutstandingCheck(t *testing.T) {
	for state, want := range map[string]Tool{"recorded": Lease, "absent": Outbox, "unknown": Outbox} {
		t.Run(state, func(t *testing.T) {
			trace := []Call{{Dispatch, Evidence{State: state}}}
			seen := map[Tool]bool{Timeline: true, Dispatch: true}
			if got := outstandingCheck(trace, seen); got != want {
				t.Fatalf("outstanding check = %q, want %q", got, want)
			}
			seen[want] = true
			if got := outstandingCheck(trace, seen); got != "" {
				t.Errorf("unexpected outstanding check %q", got)
			}
		})
	}
}
