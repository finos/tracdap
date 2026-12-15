#!/usr/bin/env bash
# Wrapper around ./gradlew for CI integration workflows that retries on HTTP 429.
#
# Why this exists:
# - integration-cloud.yaml and integration-sql.yaml launch 11 Java container jobs
#   concurrently. While gradle/actions/setup-gradle caches dependencies on normal
#   runs, cold-cache runs (after a dependency/plugin version bump or GitHub cache
#   eviction) still send a burst of parallel requests from shared runner IPs that
#   can trigger Maven Central / Gradle Plugin Portal HTTP 429 (Too Many Requests).
# - Gradle 8.x does not retry HTTP 429 responses automatically, so without this
#   wrapper a transient 429 fails the job during configuration before tests run.
# - Retries use jittered exponential backoff and trigger ONLY on "status code 429";
#   compilation, test, and configuration failures exit immediately.

set -euo pipefail

max_attempts=4
delay=15

for attempt in $(seq 1 "${max_attempts}"); do
    log_file=$(mktemp)
    set +e
    ./gradlew "$@" 2>&1 | tee "${log_file}"
    rc=${PIPESTATUS[0]}
    set -e

    if [ "${rc}" -eq 0 ]; then
        rm -f "${log_file}"
        exit 0
    fi

    if [ "${attempt}" -lt "${max_attempts}" ] && grep -q "status code 429" "${log_file}"; then
        rm -f "${log_file}"
        sleep_sec=$((delay + RANDOM % 10))
        echo "::warning::Gradle hit HTTP 429 from Maven/plugin repository (attempt ${attempt}/${max_attempts}); retrying in ${sleep_sec}s..."
        sleep "${sleep_sec}"
        delay=$((delay * 2))
        continue
    fi

    rm -f "${log_file}"
    exit "${rc}"
done
