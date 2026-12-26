// Package renderqueue investigates a render queue that publishes per-job status.
package renderqueue

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/learning-developer555/incident-investigator/engine"
)

type Source struct{ BaseURL string }

// Status is the example GET /jobs/{id} response contract.
type Status struct {
	ID       string `json:"id"`
	Queue    string `json:"queue"`
	Renderer string `json:"renderer"`
	Artifact string `json:"artifact"`
}

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

var client = &http.Client{
	Timeout:       5 * time.Second,
	Transport:     &http.Transport{},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (s Source) Snapshot(ctx context.Context, id string) (map[string]engine.Evidence, error) {
	if !idPattern.MatchString(id) {
		return nil, fmt.Errorf("invalid render job ID")
	}
	u, err := url.Parse(s.BaseURL)
	if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") {
		return nil, fmt.Errorf("INCIDENT_RENDER_URL must be a loopback HTTP base URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.JoinPath("jobs", id).String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("render status request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("render status returned HTTP %d", resp.StatusCode)
	}
	const limit = 16 << 10
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	var status Status
	if len(raw) > limit || json.Unmarshal(raw, &status) != nil || status.ID != id ||
		!known(status.Queue, "waiting", "dispatched", "unknown") ||
		!known(status.Renderer, "idle", "running", "failed", "succeeded", "unknown") ||
		!known(status.Artifact, "present", "missing", "unknown") {
		return nil, fmt.Errorf("invalid render status for job %s", id)
	}
	return map[string]engine.Evidence{
		"queue":    {ID: id + ":queue", State: status.Queue},
		"renderer": {ID: id + ":renderer", State: status.Renderer},
		"artifact": {ID: id + ":artifact", State: status.Artifact},
	}, nil
}

func known(state string, allowed ...string) bool {
	for _, value := range allowed {
		if state == value {
			return true
		}
	}
	return false
}

func Runbook(read engine.Lookup) (engine.Decision, error) {
	queue, err := read("queue")
	if err != nil {
		return engine.Decision{}, err
	}
	decision := engine.Decision{Diagnosis: "insufficient_evidence", Citations: []string{queue.ID},
		NextCheck: "Check queue and renderer progress again."}
	if queue.State != "dispatched" {
		return decision, nil
	}
	renderer, err := read("renderer")
	if err != nil {
		return engine.Decision{}, err
	}
	decision.Citations = append(decision.Citations, renderer.ID)
	switch renderer.State {
	case "failed":
		decision.Diagnosis, decision.NextCheck = "renderer_failed", "Review the renderer logs for this job."
	case "succeeded":
		artifact, err := read("artifact")
		if err != nil {
			return engine.Decision{}, err
		}
		decision.Citations = append(decision.Citations, artifact.ID)
		switch artifact.State {
		case "missing":
			decision.Diagnosis, decision.NextCheck = "render_artifact_missing", "Check the artifact upload and storage destination."
		case "present":
			decision.Diagnosis, decision.NextCheck = "job_finished", "Verify the rendered output is accessible."
		}
	}
	return decision, nil
}
