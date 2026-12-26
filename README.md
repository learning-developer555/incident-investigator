# Incident Investigator for Go

Incident Investigator is a read-only Go engine for stalled background jobs. It ships with a PostgreSQL integration for the Distributed File Processor and a public HTTP render-queue example.

[Sample investigation report](docs/sample-report.json) · [Run the Kafka outage demo](#watch-an-upload-stall-and-recover) · [Connect your service](#connect-your-service) · [MIT license](LICENSE)

In live mode a service runbook decides which observations to inspect, returns a finding or abstains, and suggests an operator check. The engine validates the citations. Local Ollama can explain the report on request. The standalone agent remains available in the replay benchmark.

## Run the demo

Requires Go 1.26.1 or newer. The replay fixtures are synthetic and run without Kafka, Docker, or access to any running project.

```sh
go run ./cmd/investigate -mode baseline
```

For the three-way benchmark, run Ollama locally with `qwen3:4b-instruct` installed. Use `-model` to select a different installed model with tool calling and structured output support.

```sh
go run ./cmd/investigate -mode benchmark
go run ./cmd/investigate -mode agent -incident upload-102
```

The JSON report includes diagnosis, citations, tool order, observed evidence, per-case latency, and tool counts. A case passes only when the diagnosis matches and all required citations are present. The summaries distinguish false positives on cases that require abstention, missed diagnoses caused by abstention, and execution or validation errors. If a model run errors after looking up evidence, the report retains that partial trace and counts its calls. The CLI emits the report and exits nonzero if any case fails.

### Watch an upload stall and recover

The end-to-end demo boots a disposable copy of the file processor with its broker initially offline. It submits the bundled ZIP through the real HTTP API, waits for a failed publish attempt, and runs the Go investigator. It then starts Kafka and the workers, waits for the same job to complete, and verifies that the investigator reports the terminal state. It prints a single JSON report with both findings and the API's final record counts.

With Docker Compose and `jq` available, build the file processor image if you do not already have it. The default assumes the file processor checkout is beside this repo.

```sh
docker build -t fileprocessor-app:local ../go-distributed-file-processor
bash demo/run.sh
```

Pass an alternative checkout as the first argument. Set `DEMO_PROCESSOR_IMAGE` to use a differently tagged local image. Every run uses its own Compose project and loopback ports. The script removes its demo containers and volumes when it exits.

The earlier agent-based demo with `qwen3:4b-instruct` cited the recorded publish failure and missing dispatch. The current live demo uses the conditional Go runbook and exercises the same recovery path.

For a short recording, show HTTP 202 and the job ID first. Then show the outbox and dispatch citations behind the finding. End on that same job ID with `COMPLETED` and three processed records.

## What the comparison measures

The benchmark compares three methods against the same fixtures:

- **Fixed checklist (`baseline`).** Looks up all four observations and applies fixed classification rules.
- **Conditional checklist (`policy`).** Looks up the job and dispatch, then chooses the outbox or worker lease using dispatch state. It uses the same classification rules as the fixed checklist and runs without Ollama.
- **Ollama agent (`agent`).** Chooses tools within a bounded investigation. The runtime prompts it to continue if it stops before the minimum checks used by the conditional checklist. The final model call receives a compact list of retrieved states and can cite only IDs in the trace.

The conditional checklist isolates the value of model-driven decisions from the value of skipping a lookup. Only the evaluator reads the expected answers. Use `-mode policy` for a standalone conditional checklist run or `-mode compare` for the original fixed-checklist and agent comparison.

| Incident | Expected finding | Required evidence |
| --- | --- | --- |
| `upload-101` | Kafka publish failure | Failed publish attempts and a confirmed absent dispatch record |
| `upload-102` | Expired worker lease | Recorded dispatch and an expired lease |
| `upload-103` | Insufficient evidence | Unavailable dispatch telemetry |
| `upload-104` | Expired worker lease | Kafka dispatch was optional and the lease expired |
| `upload-105` | Insufficient evidence | A publish attempt failed while dispatch telemetry was unavailable |
| `upload-106` | Insufficient evidence | Dispatch was recorded and the lease is still active |
| `upload-107` | Insufficient evidence | Kafka acknowledged publication, but dispatch is absent |

Each scenario is synthetic and tests one slice of the investigator's supported diagnoses. Tool counts measure evidence lookups. Replay timings reflect local inference and harness overhead on in-memory fixture data.

### Observed benchmark

One local run with `qwen3:4b-instruct` produced these results:

| Method | Cases passed | Expected abstentions passed | Evidence lookups | Rejected findings |
| --- | ---: | ---: | ---: | ---: |
| Fixed checklist | 7/7 | 4/4 | 28 | 0 |
| Conditional checklist | 7/7 | 4/4 | 21 | 0 |
| Ollama agent | 4/7 | 1/4 | 22 | 3 |

The agent passed all three diagnosable cases. Go rejected its diagnoses on `upload-105`, `upload-106`, and `upload-107` because the cited observations did not support the proposed cause. The benchmark reported those as errors, retained their traces, and exited nonzero. The agent took about 235 seconds in total. Both checklists finished each replay in under one millisecond at the report's timing resolution.

For this narrow set of failure states, the conditional checklist was the most reliable way to reach a grounded finding. The agent run demonstrates tool selection and shows why its proposed findings need independent evidence validation.

## Investigate a live job

For a running [Distributed File Processor](https://github.com/learning-developer555/go-distributed-file-processor), set `INCIDENT_DATABASE_URL` to its local PostgreSQL connection string and pass the job UUID. Use a role with SELECT access to the relevant columns in `jobs` and `outbox_events`. The connection must use `127.0.0.1` or `::1`.

```sh
go run ./cmd/investigate -mode live -job "$JOB_ID"
go run ./cmd/investigate -mode live -job "$JOB_ID" -manager /absolute/path/to/raj-devops
go run ./cmd/investigate -mode live -job "$JOB_ID" -explain
```

The file processor connector reads the job and its outbox row in one read-only PostgreSQL snapshot. The query omits filenames, payloads, raw errors, and lease tokens. The runbook returns a terminal status, a supported diagnosis, or an abstention. A missing job or failed database read exits with an error.

With `-explain`, Ollama receives the Go finding, recommended next check, and cited observation states. The report still returns if the model is unavailable. Optional prose and model errors appear in separate fields from the finding.

The optional `-manager` flag calls `docker_status` on a locally installed Raj DevOps Manager over MCP stdio. The report includes the four file processor service statuses it finds. This is a separate observation from the job snapshot and is displayed as supplementary context. No private tunnel or control flags are required. If the manager is unavailable, the job finding is still returned with a manager error. [MCP Go SDK](https://github.com/modelcontextprotocol/go-sdk)

### Reproduce the live demo in isolation

With the file processor checked out beside this repo, start a disposable PostgreSQL instance. The password below is only for this loopback demo.

```sh
docker run --rm -d --name incident-investigator-demo-pg \
  -p 127.0.0.1:55439:5432 -e POSTGRES_PASSWORD=demo-local-only \
  -e POSTGRES_DB=fileprocessor postgres:17
docker exec incident-investigator-demo-pg pg_isready -h 127.0.0.1 -U postgres -d fileprocessor
```

Once PostgreSQL reports it is ready, apply the schema and seed two stalled jobs:

```sh
cat ../go-distributed-file-processor/migrations/*.up.sql testdata/live-demo.sql |
  docker exec -i incident-investigator-demo-pg psql -X -v ON_ERROR_STOP=1 -U postgres -d fileprocessor
export INCIDENT_DATABASE_URL='postgres://postgres:demo-local-only@127.0.0.1:55439/fileprocessor?sslmode=disable'
go run ./cmd/investigate -mode live -job 00000000-0000-4000-8000-000000000101
go run ./cmd/investigate -mode live -job 00000000-0000-4000-8000-000000000102
docker stop incident-investigator-demo-pg
```

The jobs should report `kafka_publish_failure` and `expired_worker_lease`, respectively. This demo uses live database reads of seeded failure states, so Kafka and the workers can stay off. The optional manager still reports the regular file processor containers, since the disposable database has a different name.

## Try a second service

Start the example status API with `go run ./cmd/render-demo`. In another terminal, investigate two jobs through the same CLI:

```sh
export INCIDENT_RENDER_URL=http://127.0.0.1:8077
go run ./cmd/investigate -mode live -service render-queue -job render-101
go run ./cmd/investigate -mode live -service render-queue -job render-102
```

`render-101` reports `render_artifact_missing`; the worker succeeded but the artifact is missing. `render-102` reports `insufficient_evidence` while the renderer is active. The example server exposes synthetic job records over HTTP.

### Connect your service

1. Implement [`engine.Source`](engine/engine.go) to read a job by ID from a trusted, read-only source. Return stable evidence IDs and normalized states. Keep credentials, raw logs, and payloads out of observations.
2. Write an [`engine.Runbook`](engine/engine.go) function. Read the observations it needs through the supplied lookup, cite those IDs, and handle unknown states explicitly.
3. Call `engine.Investigate(ctx, source, runbook, jobID)` from your application or register the integration in the CLI. Test supported diagnoses and ambiguous states before relying on it. The [render queue integration](integrations/renderqueue/renderqueue.go) is a small reference implementation.

## Verify

```sh
go test ./...
go vet ./...
bash scripts/smoke.sh
```
