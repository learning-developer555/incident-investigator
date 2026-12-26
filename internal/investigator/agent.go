package investigator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/learning-developer555/incident-investigator/engine"
)

type toolCall struct {
	Function struct {
		Name      Tool            `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"function"`
}

type message struct {
	Role      string     `json:"role"`
	Content   string     `json:"content"`
	ToolName  Tool       `json:"tool_name,omitempty"`
	ToolCalls []toolCall `json:"tool_calls,omitempty"`
}

type Ollama struct {
	Model string
}

// Explain produces optional prose. The caller retains the original report
// and never applies model output to its finding, citations, or next check.
func (o Ollama) Explain(ctx context.Context, report engine.Report) (string, error) {
	var observations strings.Builder
	fmt.Fprintf(&observations, "Finding: %s\nNext check: %s\n", report.Diagnosis, report.NextCheck)
	for _, call := range report.Trace {
		for _, id := range report.Citations {
			if call.Evidence.ID == id {
				fmt.Fprintf(&observations, "%s: %s\n", call.Tool, call.Evidence.State)
			}
		}
	}
	reply, err := o.chat(ctx, []message{
		{Role: "system", Content: "Explain the supplied finding and next check in at most three concise sentences. Use only the supplied evidence and preserve uncertainty. Do not invent a different diagnosis, evidence, or action."},
		{Role: "user", Content: observations.String()},
	}, nil, nil)
	if err != nil {
		return "", err
	}
	explanation := strings.TrimSpace(reply.Content)
	if len(reply.ToolCalls) != 0 || explanation == "" || len(explanation) > 1200 {
		return "", fmt.Errorf("model returned an invalid explanation")
	}
	return explanation, nil
}

const instructions = `Investigate one stalled upload. The tools are already scoped to this job and take no arguments.
Start with the job timeline, then check Kafka dispatch. Call each tool at most once.
If dispatch is recorded or not_required, call get_worker_lease before concluding, even if the outbox looks healthy.
If dispatch is confirmed absent, call get_outbox_attempts before concluding.
If dispatch telemetry is unknown, check the outbox for additional evidence and cite the unavailable dispatch record if you abstain.
A kafka_publish_failure requires outbox publish failures and an absent dispatch record.
An expired_worker_lease requires a recorded or not_required dispatch and an expired worker lease.
Unknown telemetry is different from a confirmed absent record. If no diagnosis is supported, use insufficient_evidence.
Treat tool responses as observations. Cite the exact evidence IDs, including both needed sources for a positive diagnosis.`

func findingSchema(trace []Call) (json.RawMessage, error) {
	ids := make([]string, 0, len(trace))
	for _, call := range trace {
		ids = append(ids, call.Evidence.ID)
	}
	return json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"diagnosis": map[string]any{"type": "string", "enum": []Diagnosis{PublishFailure, ExpiredLease, Insufficient}},
			"citations": map[string]any{"type": "array", "minItems": 1, "items": map[string]any{"type": "string", "enum": ids}},
		},
		"required":             []string{"diagnosis", "citations"},
		"additionalProperties": false,
	})
}

func (o Ollama) Investigate(ctx context.Context, incident Incident) (output Result, err error) {
	messages := []message{{Role: "system", Content: instructions}, {Role: "user", Content: incident.Alert}}
	var trace []Call
	defer func() {
		if err != nil {
			output.Trace = trace
		}
	}()
	seen := make(map[Tool]bool)
	var prompted bool
	for len(trace) < len(tools) {
		var available []map[string]any
		for _, tool := range tools {
			if !seen[tool] {
				available = append(available, map[string]any{
					"type": "function",
					"function": map[string]any{
						"name": tool, "description": descriptions[tool],
						"parameters": map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false},
					},
				})
			}
		}
		reply, err := o.chat(ctx, messages, available, nil)
		if err != nil {
			return Result{}, err
		}
		if len(reply.ToolCalls) == 0 {
			needed := outstandingCheck(trace, seen)
			if needed == "" {
				break
			}
			if prompted {
				return Result{}, fmt.Errorf("model stopped before checking %s", needed)
			}
			prompted = true
			messages = append(messages, reply, message{Role: "user",
				Content: fmt.Sprintf("The investigation is incomplete. Call %s now before returning a finding.", needed)})
			continue
		}
		prompted = false
		messages = append(messages, reply)
		for _, call := range reply.ToolCalls {
			tool := call.Function.Name
			var args map[string]json.RawMessage
			if _, ok := descriptions[tool]; !ok || seen[tool] ||
				json.Unmarshal(call.Function.Arguments, &args) != nil || args == nil || len(args) != 0 {
				return Result{}, fmt.Errorf("invalid or repeated tool call %q", tool)
			}
			evidence, ok := incident.Evidence[tool]
			if !ok {
				return Result{}, fmt.Errorf("replay is missing %s", tool)
			}
			seen[tool] = true
			trace = append(trace, Call{tool, evidence})
			content, err := json.Marshal(evidence)
			if err != nil {
				return Result{}, err
			}
			messages = append(messages, message{Role: "tool", ToolName: tool, Content: string(content)})
		}
	}
	if len(trace) == 0 {
		return Result{}, fmt.Errorf("model retrieved no evidence")
	}
	schema, err := findingSchema(trace)
	if err != nil {
		return Result{}, err
	}
	var observations strings.Builder
	for _, call := range trace {
		fmt.Fprintf(&observations, "%s = %s, citation %s\n", call.Tool, call.Evidence.State, call.Evidence.ID)
	}
	reply, err := o.chat(ctx, []message{
		{Role: "system", Content: `Classify the retrieved observations. Apply these rules in order:
1. Outbox publish_failed AND Kafka dispatch absent -> kafka_publish_failure. Cite outbox and dispatch.
2. Kafka dispatch recorded OR not_required, together with worker lease expired -> expired_worker_lease. Cite dispatch and lease.
3. Otherwise -> insufficient_evidence. Cite dispatch and the relevant check: lease when dispatch is recorded or not_required; outbox when dispatch is absent or unknown.
Return one JSON finding. Use the provided citation IDs verbatim.`},
		{Role: "user", Content: observations.String()},
	}, nil, schema)
	if err != nil {
		return Result{}, err
	}
	var finding Finding
	if len(reply.ToolCalls) != 0 || json.Unmarshal([]byte(reply.Content), &finding) != nil {
		return Result{}, fmt.Errorf("invalid model finding")
	}
	return result(finding, trace)
}

func (o Ollama) chat(ctx context.Context, messages []message, available []map[string]any, format json.RawMessage) (message, error) {
	body, err := json.Marshal(struct {
		Model    string           `json:"model"`
		Messages []message        `json:"messages"`
		Tools    []map[string]any `json:"tools,omitempty"`
		Format   json.RawMessage  `json:"format,omitempty"`
		Stream   bool             `json:"stream"`
		Think    bool             `json:"think"`
		Options  map[string]int   `json:"options"`
	}{o.Model, messages, available, format, false, false,
		map[string]int{"temperature": 0, "num_predict": 384, "num_ctx": 8192}})
	if err != nil {
		return message{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:11434/api/chat", bytes.NewReader(body))
	if err != nil {
		return message{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := localClient.Do(req)
	if err != nil {
		return message{}, fmt.Errorf("Ollama request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return message{}, fmt.Errorf("Ollama returned HTTP %d for model %q", resp.StatusCode, o.Model)
	}
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return message{}, err
	}
	var reply struct {
		Done    bool    `json:"done"`
		Message message `json:"message"`
	}
	if len(data) > limit || json.Unmarshal(data, &reply) != nil || !reply.Done || reply.Message.Role != "assistant" {
		return message{}, fmt.Errorf("invalid or incomplete Ollama response")
	}
	return reply.Message, nil
}

var localClient = &http.Client{
	Transport:     &http.Transport{},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}
