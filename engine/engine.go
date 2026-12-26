// Package engine runs read-only, evidence-scoped service investigations.
package engine

import (
	"context"
	"fmt"
)

type Evidence struct {
	ID    string         `json:"id"`
	State string         `json:"state"`
	Facts map[string]any `json:"facts"`
}

type Call struct {
	Tool     string   `json:"tool"`
	Evidence Evidence `json:"evidence"`
}

type Decision struct {
	Diagnosis string   `json:"diagnosis"`
	Citations []string `json:"citations"`
	NextCheck string   `json:"next_check"`
}

type Report struct {
	Decision
	Trace []Call `json:"trace"`
}

// Source reads one job's observations. Represent unavailable individual
// observations as an explicit state if the runbook can handle them.
type Source interface {
	Snapshot(context.Context, string) (map[string]Evidence, error)
}

type Lookup func(name string) (Evidence, error)

// Runbook selects observations and interprets service-specific states.
type Runbook func(Lookup) (Decision, error)

// Investigate enforces that every citation points to an observation read by the
// runbook. Service-specific diagnosis conditions belong in the runbook.
func Investigate(ctx context.Context, source Source, runbook Runbook, job string) (Report, error) {
	snapshot, err := source.Snapshot(ctx, job)
	if err != nil {
		return Report{}, err
	}
	var trace []Call
	retrieved := make(map[string]bool)
	var lookupErr error
	decision, err := runbook(func(name string) (Evidence, error) {
		if lookupErr != nil {
			return Evidence{}, lookupErr
		}
		if lookupErr = ctx.Err(); lookupErr != nil {
			return Evidence{}, lookupErr
		}
		e, ok := snapshot[name]
		if !ok || e.ID == "" || e.State == "" || retrieved[e.ID] {
			lookupErr = fmt.Errorf("missing, invalid, or duplicate observation %q", name)
			return Evidence{}, lookupErr
		}
		retrieved[e.ID] = true
		trace = append(trace, Call{Tool: name, Evidence: e})
		return e, nil
	})
	if err != nil {
		return Report{}, err
	}
	if lookupErr != nil {
		return Report{}, lookupErr
	}
	if decision.Diagnosis == "" || decision.NextCheck == "" || len(decision.Citations) == 0 {
		return Report{}, fmt.Errorf("incomplete runbook decision")
	}
	for _, id := range decision.Citations {
		if !retrieved[id] {
			return Report{}, fmt.Errorf("citation %q was repeated or never retrieved", id)
		}
		delete(retrieved, id)
	}
	return Report{Decision: decision, Trace: trace}, nil
}
