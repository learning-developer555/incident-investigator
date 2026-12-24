# Incident Investigator for Go

Three uploads show the same alert: accepted two minutes ago, still no result. One stalled before Kafka dispatch, one lost its worker lease after dispatch, and one has incomplete telemetry.

The agent selects job-scoped tools, cites observations from their responses, and returns a suggested operator check. Go validates that cited evidence was retrieved and that the observed states support a positive diagnosis. When the evidence is inconclusive, the agent can abstain.

## Run the demo

Requires Go 1.26.1 or newer. The fixtures are synthetic and replay locally without Kafka, Docker, or access to any running project.

```sh
go run ./cmd/investigate -mode baseline
```

For the agent comparison, run Ollama locally with `qwen3:4b-instruct` installed. Use `-model` to select a different installed model with tool calling and structured output support.

```sh
go run ./cmd/investigate -mode compare
go run ./cmd/investigate -mode agent -incident upload-102
```

The JSON report includes diagnosis, citations, tool order, observed evidence, per-case latency, and tool counts. A case passes only when the diagnosis matches and all required citations are present. A model error fails the case even when the expected outcome is abstention. The CLI exits nonzero if any case fails.

## What the comparison measures

The baseline collects all four observations and applies fixed rules. The model chooses tools within a bounded investigation. If it stops before checking the job timeline, dispatch, or the evidence source indicated by dispatch, Go prompts it once to continue. The final model call receives a compact list of retrieved states, with allowed citation IDs derived from the trace. Both methods receive the same incident alert and observe the same fixture data. The expected answers stay in the evaluator and are never included in model requests.

| Incident | Expected finding | Required evidence |
| --- | --- | --- |
| `upload-101` | Kafka publish failure | Failed publish attempts and a confirmed absent dispatch record |
| `upload-102` | Expired worker lease | Recorded dispatch and an expired lease |
| `upload-103` | Insufficient evidence | Unavailable dispatch telemetry |

In one local run with `qwen3:4b-instruct`, both methods passed all three cases, including the expected abstention. The agent made 9 evidence calls and took 20–27 seconds per case. The baseline made 12 evidence calls and ran without model inference. This measures behavior on three synthetic replays.

The current version is a replay harness. It makes model requests only to localhost and uses synthetic tool responses. The scenarios model the [Distributed File Processor](https://github.com/learning-developer555/go-distributed-file-processor). Live diagnostics from Raj DevOps Manager are a separate integration.

## Verify

```sh
go test ./...
go vet ./...
```
