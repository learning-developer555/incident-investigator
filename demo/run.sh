#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
processor=${1:-"$root/../go-distributed-file-processor"}
if [[ $# -gt 1 || ! -f "$processor/testdata/sample-transactions.zip" ||
      ! -f "$processor/migrations/000006_add_job_dispatch.up.sql" ]]; then
    echo "Usage: bash demo/run.sh [path-to-go-distributed-file-processor]" >&2
    exit 2
fi
for command in curl docker go jq; do
    command -v "$command" >/dev/null || { echo "Required command: $command" >&2; exit 2; }
done

model=${INCIDENT_MODEL:-qwen3:4b-instruct}
if ! curl --fail --silent --show-error --max-time 5 http://127.0.0.1:11434/api/tags |
    jq -e --arg model "$model" '.models | any(.name == $model)' >/dev/null; then
    echo "Start local Ollama with $model installed before running the demo." >&2
    exit 2
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/incident-demo.XXXXXXXX")
suffix=$(basename "$work" | tr '[:upper:]' '[:lower:]')
project="investigator-${suffix#incident-demo.}"
compose=(docker compose --env-file /dev/null -p "$project" -f "$root/demo/compose.yaml")
started=0
cleanup() {
    local status=$?
    trap - EXIT
    if [[ $started == 1 ]] && ! "${compose[@]}" down --volumes --timeout 5 >&2; then
        echo "Could not clean up disposable Compose project $project." >&2
        if [[ $status == 0 ]]; then
            status=1
        fi
    fi
    rm -f -- "$work/investigate" "$work/upload.json" "$work/job.json" "$work/outage.json" "$work/recovered.json"
    rmdir -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export DEMO_PROCESSOR_IMAGE=${DEMO_PROCESSOR_IMAGE:-fileprocessor-app:local}
if ! docker image inspect "$DEMO_PROCESSOR_IMAGE" >/dev/null; then
    echo "Build $DEMO_PROCESSOR_IMAGE from the file processor checkout before running the demo." >&2
    exit 2
fi
(cd "$root" && go build -o "$work/investigate" ./cmd/investigate)

echo "Starting disposable Compose project $project with Kafka offline." >&2
started=1
"${compose[@]}" up -d --wait --wait-timeout 90 postgres redis storage >&2
cat "$processor"/migrations/*.up.sql |
    "${compose[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U processor -d fileprocessor >&2
"${compose[@]}" up -d --wait --wait-timeout 90 api publisher >&2

api_url="http://$("${compose[@]}" port api 8080)"
db_addr=$("${compose[@]}" port postgres 5432)
export INCIDENT_DATABASE_URL="postgres://processor:demo-local-only@$db_addr/fileprocessor?sslmode=disable"
http_status=$(curl --fail --silent --show-error --max-time 30 --output "$work/upload.json" \
    --write-out '%{http_code}' -F "file=@$processor/testdata/sample-transactions.zip" \
    "$api_url/api/v1/files/upload")
if [[ "$http_status" != 202 ]]; then
    echo "Expected HTTP 202 for the upload, received $http_status." >&2
    exit 1
fi
job=$(jq -er '.job.id | select(test("^[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}$"))' "$work/upload.json")
echo "Upload accepted as $job. Waiting for a recorded outbox retry." >&2

deadline=$((SECONDS + 90))
failed_publish=f
while (( SECONDS < deadline )); do
    failed_publish=$(printf '%s\n' \
        "SELECT EXISTS (SELECT 1 FROM outbox_events WHERE job_id = :'job'::uuid AND event_type = 'file.uploaded' AND status = 'PENDING' AND attempt_count > 0 AND last_error <> '');" |
        "${compose[@]}" exec -T postgres psql -XAt -v ON_ERROR_STOP=1 -v "job=$job" -U processor -d fileprocessor)
    [[ "$failed_publish" != t ]] || break
    sleep 1
done
if [[ "$failed_publish" != t ]]; then
    echo "No persisted outbox retry was observed for $job." >&2
    exit 1
fi

"$work/investigate" -mode live -job "$job" -model "$model" -timeout 2m >"$work/outage.json"
jq -e --arg job "$job" '
    .job == $job
    and .result.diagnosis == "kafka_publish_failure"
    and (.result.citations | index($job + ":outbox") != null)
    and (.result.citations | index($job + ":dispatch") != null)
' "$work/outage.json" >/dev/null || {
    echo "The outage finding did not identify Kafka publishing with both required citations." >&2
    jq '.result' "$work/outage.json" >&2
    exit 1
}

echo "Verified the Kafka publish diagnosis. Starting the demo broker and workers." >&2
"${compose[@]}" up -d --wait --wait-timeout 120 kafka >&2
"${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:19092 \
    --create --if-not-exists --topic file-processing.jobs --partitions 1 --replication-factor 1 >&2
"${compose[@]}" up -d consumer worker >&2

deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
    curl --fail --silent --show-error --max-time 10 --output "$work/job.json" "$api_url/api/v1/jobs/$job"
    state=$(jq -er '.status' "$work/job.json")
    case "$state" in
        COMPLETED) break ;;
        FAILED) echo "The demo upload failed after the broker started." >&2; exit 1 ;;
    esac
    sleep 2
done
jq -e --arg job "$job" '
    .id == $job and .status == "COMPLETED"
    and .processed_records == 3 and .failed_records == 0
' "$work/job.json" >/dev/null
"$work/investigate" -mode live -job "$job" >"$work/recovered.json"
jq -e --arg job "$job" '.job == $job and .result.diagnosis == "job_finished"' "$work/recovered.json" >/dev/null
echo "Verified that the original job completed with three processed records." >&2

jq -n --arg job "$job" --slurpfile outage "$work/outage.json" --slurpfile recovered "$work/recovered.json" \
    --slurpfile api "$work/job.json" '
    {job: $job, accepted_http_status: 202, outage: $outage[0].result, recovered: $recovered[0].result,
     final_api_status: ($api[0] | {status, processed_records, failed_records})}
'
