#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

work=$(mktemp -d)
server_pid=
cleanup() {
    if [[ -n "$server_pid" ]]; then
        if kill -0 "$server_pid" 2>/dev/null; then
            kill "$server_pid" 2>/dev/null || true
        fi
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -f -- "$work/investigate" "$work/render-demo" "$work/server.log" "$work/report.json"
    rmdir -- "$work"
}
trap cleanup EXIT

go build -o "$work/investigate" ./cmd/investigate
go build -o "$work/render-demo" ./cmd/render-demo
"$work/investigate" -mode policy | jq -e '
    .summary.policy as $s | $s.cases >= 7 and $s.passed == $s.cases
' >/dev/null

export INCIDENT_RENDER_URL=http://127.0.0.1:8077
if curl --silent --max-time 1 "$INCIDENT_RENDER_URL" >/dev/null; then
    echo "Port 8077 is already in use." >&2
    exit 1
fi
"$work/render-demo" >"$work/server.log" 2>&1 &
server_pid=$!
if ! curl --fail --silent --show-error --retry 10 --retry-connrefused --retry-delay 1 \
    --max-time 2 "$INCIDENT_RENDER_URL/jobs/render-101" >/dev/null; then
    sed -n '1,20p' "$work/server.log" >&2
    exit 1
fi

"$work/investigate" -mode live -service render-queue -job render-101 >"$work/report.json"
jq -e '
    .job == "render-101"
    and .result.diagnosis == "render_artifact_missing"
    and .result.citations == ["render-101:queue","render-101:renderer","render-101:artifact"]
' "$work/report.json" >/dev/null
diff -u <(jq -S . docs/sample-report.json) <(jq -S . "$work/report.json")
"$work/investigate" -mode live -service render-queue -job render-102 | jq -e '
    .job == "render-102" and .result.diagnosis == "insufficient_evidence"
' >/dev/null
echo "Replay and render integration smoke checks passed."
