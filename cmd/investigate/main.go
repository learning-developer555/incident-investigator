package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"time"

	"incident-investigator/internal/investigator"
)

type report struct {
	Incident       string               `json:"incident"`
	Method         string               `json:"method"`
	Expected       investigator.Finding `json:"expected"`
	Result         *investigator.Result `json:"result,omitempty"`
	Error          string               `json:"error,omitempty"`
	DiagnosisMatch bool                 `json:"diagnosis_match"`
	CitationMatch  bool                 `json:"required_citations_present"`
	Passed         bool                 `json:"passed"`
	ToolCalls      int                  `json:"tool_calls"`
	LatencyMS      int64                `json:"latency_ms"`
}

type summary struct {
	Cases               int `json:"cases"`
	Passed              int `json:"passed"`
	ExpectedAbstentions int `json:"expected_abstentions"`
	PassedAbstentions   int `json:"passed_abstentions"`
	SuccessfulToolCalls int `json:"successful_tool_calls"`
}

func run(ctx context.Context) error {
	mode := flag.String("mode", "baseline", "baseline, agent, or compare")
	path := flag.String("fixtures", "testdata/incidents.json", "incident replay file")
	id := flag.String("incident", "", "run only this incident ID")
	model := flag.String("model", "qwen3:4b-instruct", "installed local Ollama model")
	timeout := flag.Duration("timeout", 90*time.Second, "per-case timeout")
	flag.Parse()
	if (*mode != "baseline" && *mode != "agent" && *mode != "compare") || *timeout <= 0 || flag.NArg() != 0 {
		return fmt.Errorf("use -mode baseline, agent, or compare, a positive -timeout, and no positional arguments")
	}
	incidents, err := investigator.Load(*path)
	if err != nil {
		return err
	}
	var reports []report
	totals := make(map[string]summary)
	agent := investigator.Ollama{Model: *model}
	methods := []string{*mode}
	if *mode == "compare" {
		methods = []string{"baseline", "agent"}
	}
	var failures int
	for _, incident := range incidents {
		if *id != "" && incident.ID != *id {
			continue
		}
		for _, method := range methods {
			if err := ctx.Err(); err != nil {
				return err
			}
			caseCtx, cancel := context.WithTimeout(ctx, *timeout)
			start := time.Now()
			var result investigator.Result
			var err error
			if method == "agent" {
				result, err = agent.Investigate(caseCtx, incident)
			} else {
				result, err = investigator.Baseline(incident)
			}
			cancel()
			row := report{Incident: incident.ID, Method: method, Expected: incident.Expected, LatencyMS: time.Since(start).Milliseconds()}
			total := totals[method]
			total.Cases++
			if incident.Expected.Diagnosis == investigator.Insufficient {
				total.ExpectedAbstentions++
			}
			if err != nil {
				row.Error = err.Error()
			} else {
				row.Result = &result
				row.ToolCalls = len(result.Trace)
				total.SuccessfulToolCalls += row.ToolCalls
				row.DiagnosisMatch = result.Diagnosis == incident.Expected.Diagnosis
				row.CitationMatch = true
				for _, required := range incident.Expected.Citations {
					row.CitationMatch = row.CitationMatch && slices.Contains(result.Citations, required)
				}
				row.Passed = row.DiagnosisMatch && row.CitationMatch
			}
			if row.Passed {
				total.Passed++
				if incident.Expected.Diagnosis == investigator.Insufficient {
					total.PassedAbstentions++
				}
			} else {
				failures++
			}
			totals[method] = total
			reports = append(reports, row)
		}
	}
	if len(reports) == 0 {
		return fmt.Errorf("no incident matched %q", *id)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(struct {
		Summary map[string]summary `json:"summary"`
		Reports []report           `json:"reports"`
	}{totals, reports}); err != nil {
		return err
	}
	if failures > 0 {
		return fmt.Errorf("%d evaluation runs failed", failures)
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
