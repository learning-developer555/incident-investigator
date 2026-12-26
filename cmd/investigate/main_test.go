package main

import (
	"errors"
	"testing"
	"time"

	"github.com/learning-developer555/incident-investigator/internal/investigator"
)

func TestScoreSeparatesErrorsAndIncorrectAbstentions(t *testing.T) {
	expected := investigator.Finding{Diagnosis: investigator.PublishFailure, Citations: []string{"dispatch", "outbox"}}
	output := investigator.Result{
		Finding: investigator.Finding{Diagnosis: investigator.Insufficient, Citations: []string{"dispatch", "outbox"}},
		Trace:   []investigator.Call{{Tool: investigator.Dispatch}, {Tool: investigator.Outbox}},
	}
	total, row := score(summary{}, expected, output, nil, 2*time.Millisecond)
	if row.Passed || !row.CitationMatch || total.MissedDiagnoses != 1 || total.Errors != 0 || total.SuccessfulToolCalls != 2 {
		t.Fatalf("incorrect score for unsupported abstention: %+v, %+v", total, row)
	}
	total, row = score(total, expected, output, errors.New("model unavailable"), 3*time.Millisecond)
	if row.Passed || len(row.TraceOnError) != 2 || total.Errors != 1 || total.MissedDiagnoses != 1 ||
		total.ToolCalls != 4 || total.SuccessfulToolCalls != 2 || total.TotalLatencyMS != 5 {
		t.Fatalf("incorrect score for model error: %+v, %+v", total, row)
	}
}

func TestScoreRequiresCitationsForAbstention(t *testing.T) {
	expected := investigator.Finding{Diagnosis: investigator.Insufficient, Citations: []string{"worker"}}
	output := investigator.Result{Finding: investigator.Finding{Diagnosis: investigator.Insufficient, Citations: []string{"dispatch"}}}
	total, row := score(summary{}, expected, output, nil, 0)
	if row.Passed || !row.DiagnosisMatch || total.ExpectedAbstentions != 1 || total.PassedAbstentions != 0 {
		t.Fatalf("incorrect score for poorly grounded abstention: %+v, %+v", total, row)
	}
	output.Diagnosis = investigator.ExpiredLease
	total, row = score(total, expected, output, nil, 0)
	if row.Passed || total.FalsePositives != 1 || total.MissedDiagnoses != 0 {
		t.Fatalf("incorrect score for false positive: %+v, %+v", total, row)
	}
}
