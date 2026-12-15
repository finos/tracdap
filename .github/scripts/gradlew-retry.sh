#!/usr/bin/env bash
# Wrapper around ./gradlew that retries when Maven Central or the Gradle Plugin
# Portal returns HTTP 429 (Too Many Requests) during cold dependency resolution.
# Non-429 failures (e.g. compilation or test failures) exit immediately.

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
