package investigator

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/learning-developer555/incident-investigator/engine"
)

type Tool string

const (
	Timeline Tool = "get_job_timeline"
	Outbox   Tool = "get_outbox_attempts"
	Dispatch Tool = "get_kafka_dispatch"
	Lease    Tool = "get_worker_lease"
)

var tools = []Tool{Timeline, Outbox, Dispatch, Lease}

var descriptions = map[Tool]string{
	Timeline: "Read the job's current state, age, and observation time.",
	Outbox:   "Read publish attempts, last broker error, and acknowledgement state.",
	Dispatch: "Read whether the Kafka consumer durably recorded dispatch.",
	Lease:    "Read worker claim, heartbeat, lease expiry, and completion state.",
}

type Diagnosis string

const (
	PublishFailure Diagnosis = "kafka_publish_failure"
	ExpiredLease   Diagnosis = "expired_worker_lease"
	Insufficient   Diagnosis = "insufficient_evidence"
	Finished       Diagnosis = "job_finished"
)

var nextCheck = map[Diagnosis]string{
	PublishFailure: "Check Kafka availability and the outbox publisher retry backlog.",
	ExpiredLease:   "Check worker availability and whether an active worker reclaimed the expired lease.",
	Insufficient:   "Check whether the job is still progressing and collect any missing job telemetry.",
	Finished:       "Review the job's final state and record counts in the file processor.",
}

type Evidence struct {
	ID    string         `json:"id"`
	State string         `json:"state"`
	Facts map[string]any `json:"facts"`
}

type Finding struct {
	Diagnosis Diagnosis `json:"diagnosis"`
	Citations []string  `json:"citations"`
}

type Result struct {
	Finding
	NextCheck string `json:"next_check"`
	Trace     []Call `json:"trace"`
}

type Call struct {
	Tool     Tool     `json:"tool"`
	Evidence Evidence `json:"evidence"`
}

type Incident struct {
	ID       string            `json:"id"`
	Alert    string            `json:"alert"`
	Evidence map[Tool]Evidence `json:"evidence"`
	Expected Finding           `json:"expected"`
}

func Load(path string) ([]Incident, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var incidents []Incident
	if err := json.Unmarshal(data, &incidents); err != nil {
		return nil, err
	}
	if len(incidents) == 0 {
		return nil, fmt.Errorf("no incidents")
	}
	ids := make(map[string]bool)
	for _, incident := range incidents {
		if incident.ID == "" || incident.Alert == "" || ids[incident.ID] || len(incident.Evidence) != len(tools) {
			return nil, fmt.Errorf("invalid or duplicate incident %q", incident.ID)
		}
		ids[incident.ID] = true
		var calls []Call
		evidenceIDs := make(map[string]bool)
		for _, tool := range tools {
			e := incident.Evidence[tool]
			if e.ID == "" || e.State == "" || evidenceIDs[e.ID] {
				return nil, fmt.Errorf("incident %s: invalid or duplicate evidence for %s", incident.ID, tool)
			}
			evidenceIDs[e.ID] = true
			calls = append(calls, Call{tool, e})
		}
		if _, err := result(incident.Expected, calls); err != nil {
			return nil, fmt.Errorf("incident %s: invalid expected finding: %w", incident.ID, err)
		}
	}
	return incidents, nil
}

func result(finding Finding, calls []Call) (Result, error) {
	check, ok := nextCheck[finding.Diagnosis]
	if !ok || len(finding.Citations) == 0 {
		return Result{}, fmt.Errorf("finding requires a supported diagnosis and citations")
	}
	retrieved := make(map[string]Tool)
	states := make(map[Tool]string)
	for _, call := range calls {
		retrieved[call.Evidence.ID] = call.Tool
		states[call.Tool] = call.Evidence.State
	}
	cited := make(map[Tool]bool)
	for _, id := range finding.Citations {
		tool, ok := retrieved[id]
		if !ok || cited[tool] {
			return Result{}, fmt.Errorf("citation %q is duplicate or was never retrieved", id)
		}
		cited[tool] = true
	}
	if finding.Diagnosis == PublishFailure && !(cited[Outbox] && cited[Dispatch]) ||
		finding.Diagnosis == ExpiredLease && !(cited[Lease] && cited[Dispatch]) {
		return Result{}, fmt.Errorf("diagnosis %q is missing required evidence sources", finding.Diagnosis)
	}
	if finding.Diagnosis == PublishFailure && !(states[Outbox] == "publish_failed" && states[Dispatch] == "absent") ||
		finding.Diagnosis == ExpiredLease && !(states[Lease] == "expired" && dispatchAllowsWork(states[Dispatch])) ||
		finding.Diagnosis == Finished && !(cited[Timeline] && terminal(states[Timeline])) {
		return Result{}, fmt.Errorf("observations do not support diagnosis %q", finding.Diagnosis)
	}
	return Result{finding, check, calls}, nil
}

func dispatchAllowsWork(state string) bool {
	return state == "recorded" || state == "not_required"
}

func terminal(state string) bool {
	return state == "completed" || state == "failed"
}

func dispatchCheck(state string) Tool {
	if dispatchAllowsWork(state) {
		return Lease
	}
	return Outbox
}

// FileProcessorRunbook routes live evidence using the same policy benchmarked
// by the replay checklist.
func FileProcessorRunbook(read engine.Lookup) (engine.Decision, error) {
	var calls []Call
	lookup := func(tool Tool) (Evidence, error) {
		raw, err := read(string(tool))
		e := Evidence(raw)
		if err == nil {
			calls = append(calls, Call{Tool: tool, Evidence: e})
		}
		return e, err
	}
	job, err := lookup(Timeline)
	if err != nil {
		return engine.Decision{}, err
	}
	if terminal(job.State) {
		return engine.Decision{Diagnosis: string(Finished), Citations: []string{job.ID}, NextCheck: nextCheck[Finished]}, nil
	}
	dispatch, err := lookup(Dispatch)
	if err != nil {
		return engine.Decision{}, err
	}
	if _, err := lookup(dispatchCheck(dispatch.State)); err != nil {
		return engine.Decision{}, err
	}
	finding, err := classifyChecklist(calls)
	if err != nil {
		return engine.Decision{}, err
	}
	return engine.Decision{Diagnosis: string(finding.Diagnosis), Citations: finding.Citations, NextCheck: finding.NextCheck}, nil
}

func outstandingCheck(trace []Call, seen map[Tool]bool) Tool {
	if !seen[Timeline] {
		return Timeline
	}
	if !seen[Dispatch] {
		return Dispatch
	}
	for _, call := range trace {
		if call.Tool == Dispatch {
			needed := dispatchCheck(call.Evidence.State)
			if !seen[needed] {
				return needed
			}
			break
		}
	}
	return ""
}

func Baseline(incident Incident) (Result, error) {
	var calls []Call
	for _, tool := range tools {
		calls = append(calls, Call{tool, incident.Evidence[tool]})
	}
	return classifyChecklist(calls)
}

// PolicyBaseline applies the same minimum evidence routing as the agent's
// runtime guard, with a fixed classifier and no model.
func PolicyBaseline(incident Incident) (Result, error) {
	dispatch := incident.Evidence[Dispatch]
	followUp := dispatchCheck(dispatch.State)
	return classifyChecklist([]Call{
		{Timeline, incident.Evidence[Timeline]},
		{Dispatch, dispatch},
		{followUp, incident.Evidence[followUp]},
	})
}

func classifyChecklist(calls []Call) (Result, error) {
	byTool := make(map[Tool]Evidence, len(calls))
	for _, call := range calls {
		byTool[call.Tool] = call.Evidence
	}
	outbox, dispatch, lease := byTool[Outbox], byTool[Dispatch], byTool[Lease]
	finding := Finding{Diagnosis: Insufficient}
	switch {
	case outbox.State == "publish_failed" && dispatch.State == "absent":
		finding = Finding{PublishFailure, []string{outbox.ID, dispatch.ID}}
	case dispatchAllowsWork(dispatch.State) && lease.State == "expired":
		finding = Finding{ExpiredLease, []string{dispatch.ID, lease.ID}}
	default:
		for _, evidence := range []Evidence{outbox, dispatch, lease} {
			if evidence.ID != "" {
				finding.Citations = append(finding.Citations, evidence.ID)
			}
		}
	}
	return result(finding, calls)
}
