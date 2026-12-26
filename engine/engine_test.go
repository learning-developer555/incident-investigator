package engine

import (
	"context"
	"testing"
)

type snapshotStub map[string]Evidence

func (s snapshotStub) Snapshot(context.Context, string) (map[string]Evidence, error) { return s, nil }

func TestInvestigateRejectsUnreadAndDuplicateCitations(t *testing.T) {
	source := snapshotStub{"one": {ID: "a", State: "ready"}, "two": {ID: "b", State: "active"}}
	for _, citations := range [][]string{{"a", "b"}, {"a", "a"}, {"another-job"}} {
		_, err := Investigate(t.Context(), source, func(read Lookup) (Decision, error) {
			if _, err := read("one"); err != nil {
				return Decision{}, err
			}
			return Decision{Diagnosis: "example", Citations: citations, NextCheck: "Check logs."}, nil
		}, "job")
		if err == nil {
			t.Errorf("accepted invalid citations %v", citations)
		}
	}
}
