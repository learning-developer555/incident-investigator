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

	"github.com/learning-developer555/incident-investigator/engine"
	"github.com/learning-developer555/incident-investigator/integrations/renderqueue"
	"github.com/learning-developer555/incident-investigator/internal/investigator"
)

type report struct {
	Incident       string               `json:"incident"`
	Method         string               `json:"method"`
	Expected       investigator.Finding `json:"expected"`
	Result         *investigator.Result `json:"result,omitempty"`
	Error          string               `json:"error,omitempty"`
	TraceOnError   []investigator.Call  `json:"trace_on_error,omitempty"`
	DiagnosisMatch bool                 `json:"diagnosis_match"`
	CitationMatch  bool                 `json:"required_citations_present"`
	Passed         bool                 `json:"passed"`
	ToolCalls      int                  `json:"tool_calls"`
	LatencyMS      int64                `json:"latency_ms"`
}

type summary struct {
	Cases               int   `json:"cases"`
	Passed              int   `json:"passed"`
	DiagnosisMatches    int   `json:"diagnosis_matches"`
	CitationMatches     int   `json:"required_citation_matches"`
	ExpectedAbstentions int   `json:"expected_abstentions"`
	PassedAbstentions   int   `json:"passed_abstentions"`
	FalsePositives      int   `json:"false_positives_on_abstention_cases"`
	MissedDiagnoses     int   `json:"abstentions_on_diagnosable_cases"`
	Errors              int   `json:"errors"`
	ToolCalls           int   `json:"total_tool_calls"`
	SuccessfulToolCalls int   `json:"successful_tool_calls"`
	TotalLatencyMS      int64 `json:"total_latency_ms"`
}

func score(total summary, expected investigator.Finding, output investigator.Result, err error, elapsed time.Duration) (summary, report) {
	row := report{Expected: expected, ToolCalls: len(output.Trace), LatencyMS: elapsed.Milliseconds()}
	total.Cases++
	total.ToolCalls += row.ToolCalls
	total.TotalLatencyMS += row.LatencyMS
	wantAbstention := expected.Diagnosis == investigator.Insufficient
	if wantAbstention {
		total.ExpectedAbstentions++
	}
	if err != nil {
		row.Error, row.TraceOnError = err.Error(), output.Trace
		total.Errors++
		return total, row
	}
	row.Result = &output
	total.SuccessfulToolCalls += row.ToolCalls
	row.DiagnosisMatch = output.Diagnosis == expected.Diagnosis
	if row.DiagnosisMatch {
		total.DiagnosisMatches++
	}
	row.CitationMatch = true
	for _, required := range expected.Citations {
		row.CitationMatch = row.CitationMatch && slices.Contains(output.Citations, required)
	}
	if row.CitationMatch {
		total.CitationMatches++
	}
	gotAbstention := output.Diagnosis == investigator.Insufficient
	switch {
	case wantAbstention && !gotAbstention:
		total.FalsePositives++
	case !wantAbstention && gotAbstention:
		total.MissedDiagnoses++
	}
	row.Passed = row.DiagnosisMatch && row.CitationMatch
	if row.Passed {
		total.Passed++
		if wantAbstention {
			total.PassedAbstentions++
		}
	}
	return total, row
}

func run(ctx context.Context) error {
	mode := flag.String("mode", "baseline", "baseline, policy, agent, compare, benchmark, or live")
	path := flag.String("fixtures", "testdata/incidents.json", "incident replay file")
	id := flag.String("incident", "", "run only this incident ID")
	model := flag.String("model", "qwen3:4b-instruct", "installed local Ollama model")
	timeout := flag.Duration("timeout", 90*time.Second, "per-case timeout")
	jobID := flag.String("job", "", "service job ID in live mode")
	manager := flag.String("manager", "", "absolute path to local raj-devops binary in live mode")
	service := flag.String("service", "", "live service: file-processor (default) or render-queue")
	explain := flag.Bool("explain", false, "request an optional Ollama explanation in live mode")
	flag.Parse()
	validModes := []string{"baseline", "policy", "agent", "compare", "benchmark", "live"}
	if !slices.Contains(validModes, *mode) || *timeout <= 0 || flag.NArg() != 0 {
		return fmt.Errorf("use -mode baseline, policy, agent, compare, benchmark, or live, a positive -timeout, and no positional arguments")
	}
	agent := investigator.Ollama{Model: *model}
	if *mode == "live" {
		if *jobID == "" || *id != "" {
			return fmt.Errorf("live mode requires -job and cannot be combined with -incident")
		}
		liveCtx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		var source engine.Source
		var runbook engine.Runbook
		switch *service {
		case "", "file-processor":
			source = investigator.FileProcessor{DatabaseURL: os.Getenv("INCIDENT_DATABASE_URL")}
			runbook = investigator.FileProcessorRunbook
		case "render-queue":
			if *manager != "" {
				return fmt.Errorf("-manager supports only the file-processor integration")
			}
			source = renderqueue.Source{BaseURL: os.Getenv("INCIDENT_RENDER_URL")}
			runbook = renderqueue.Runbook
		default:
			return fmt.Errorf("unknown live service %q", *service)
		}
		finding, err := engine.Investigate(liveCtx, source, runbook, *jobID)
		if err != nil {
			return err
		}
		output := struct {
			Job          string             `json:"job"`
			Result       engine.Report      `json:"result"`
			Explanation  string             `json:"model_explanation,omitempty"`
			ExplainError string             `json:"explanation_error,omitempty"`
			Services     *map[string]string `json:"manager_services,omitempty"`
			ManagerError string             `json:"manager_error,omitempty"`
		}{Job: *jobID, Result: finding}
		if *manager != "" {
			services, err := investigator.ManagerStatus(liveCtx, *manager)
			if err != nil {
				output.ManagerError = err.Error()
			} else {
				output.Services = &services
			}
		}
		if *explain {
			expCtx, stop := context.WithTimeout(liveCtx, 30*time.Second)
			defer stop()
			explanation, err := agent.Explain(expCtx, finding)
			if err != nil {
				output.ExplainError = err.Error()
			} else {
				output.Explanation = explanation
			}
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(output)
	}
	if *jobID != "" || *manager != "" || *service != "" || *explain {
		return fmt.Errorf("-job, -manager, -service, and -explain require -mode live")
	}
	incidents, err := investigator.Load(*path)
	if err != nil {
		return err
	}
	var reports []report
	totals := make(map[string]summary)
	methods := []string{*mode}
	if *mode == "compare" {
		methods = []string{"baseline", "agent"}
	} else if *mode == "benchmark" {
		methods = []string{"baseline", "policy", "agent"}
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
			switch method {
			case "agent":
				result, err = agent.Investigate(caseCtx, incident)
			case "policy":
				result, err = investigator.PolicyBaseline(incident)
			default:
				result, err = investigator.Baseline(incident)
			}
			elapsed := time.Since(start)
			cancel()
			total, row := score(totals[method], incident.Expected, result, err, elapsed)
			row.Incident, row.Method = incident.ID, method
			if !row.Passed {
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
	modelUsed := ""
	if slices.Contains(methods, "agent") {
		modelUsed = *model
	}
	if err := enc.Encode(struct {
		Model   string             `json:"model,omitempty"`
		Summary map[string]summary `json:"summary"`
		Reports []report           `json:"reports"`
	}{modelUsed, totals, reports}); err != nil {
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
