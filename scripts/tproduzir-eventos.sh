#!/usr/bin/env bash

# Send sensor readings that demonstrate normal, late-but-accepted,
# and too-late events for a five-minute tumbling event-time window.

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "$SCRIPT_DIR/env.sh"

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
TOPIC="${KAFKA_TOPIC:-sensor-readings}"

if ! command -v kafka-console-producer.sh >/dev/null 2>&1; then
    echo "Error: kafka-console-producer.sh was not found in PATH." >&2
    exit 1
fi

# Align the base timestamp with the beginning of the current five-minute window.
BASE_MS=$(( ($(date +%s) / 300) * 300 * 1000 ))

send_event() {
    local offset_ms="$1"
    local temperature="$2"

    printf '{"sensorId":"sensor-1","timestamp":%s,"temperature":%s}\n' \
        "$((BASE_MS + offset_ms))" "$temperature"
    sleep 2
}

echo "Sending demonstration events to '$TOPIC' at $BOOTSTRAP_SERVERS."
echo "The timestamps are event times; records are deliberately sent out of order."

{
    # First window: two ordinary readings. Expected initial average: 74 C.
    send_event 60000 70.0
    send_event 120000 78.0

    # Advance the watermark past the first window end but keep it before
    # the allowed-lateness cleanup time. The 10-second out-of-orderness
    # means 5m15s is used rather than 6m.
    send_event 315000 75.0

    # Belongs to the first window and is late, but still within allowed lateness.
    # Expected revised average for the first window: 86 C.
    send_event 240000 110.0

    # Advance the watermark beyond the first window's cleanup time.
    send_event 420000 76.0

    # Belongs to the first window but is now too late; expected side output.
    send_event 180000 99.0
} | kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"

echo "Demo events sent. Inspect the Flink TaskManager output for averages, alerts, and late readings."
