#!/usr/bin/env bash

# Build and submit Temperature Sensor Monitor from the scripts/ directory.
# Kafka must already be running; this script checks connectivity and creates
# the input topic if it does not exist. It starts the local Flink cluster if needed.

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"

if [[ ! -f "$SCRIPT_DIR/env.sh" ]]; then
    echo "Error: env.sh not found in $SCRIPT_DIR" >&2
    exit 1
fi

# shellcheck source=env.sh
source "$SCRIPT_DIR/env.sh"
cd "$PROJECT_ROOT"

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Error: required command '$1' was not found in PATH." >&2
        exit 1
    fi
}

for command in mvn curl kafka-broker-api-versions.sh kafka-topics.sh flink start-cluster.sh; do
    require_command "$command"
done

MAIN_CLASS="com.example.temperaturesensor.SensorTemperatureMonitor"
JAR_PATH="$PROJECT_ROOT/target/temperature-sensor-monitor.jar"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-sensor-readings}"
KAFKA_TOPIC_PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-1}"
KAFKA_TOPIC_REPLICATION_FACTOR="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
FLINK_WEB_URL="${FLINK_WEB_URL:-http://localhost:8081}"

if ! [[ "$KAFKA_TOPIC_PARTITIONS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: KAFKA_TOPIC_PARTITIONS must be a positive integer." >&2
    exit 1
fi

if ! [[ "$KAFKA_TOPIC_REPLICATION_FACTOR" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: KAFKA_TOPIC_REPLICATION_FACTOR must be a positive integer." >&2
    exit 1
fi

echo "==> Checking Kafka at $KAFKA_BOOTSTRAP_SERVERS..."
if ! kafka-broker-api-versions.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" >/dev/null 2>&1; then
    cat >&2 <<MESSAGE
Error: Kafka is not reachable at $KAFKA_BOOTSTRAP_SERVERS.
Start the Kafka broker first, for example:

  kafka-server-start.sh "\$KAFKA_HOME/config/kraft/reconfig-server.properties"

Then run this script again.
MESSAGE
    exit 1
fi

echo "==> Ensuring Kafka topic '$KAFKA_TOPIC' exists..."
kafka-topics.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
    --create \
    --if-not-exists \
    --topic "$KAFKA_TOPIC" \
    --partitions "$KAFKA_TOPIC_PARTITIONS" \
    --replication-factor "$KAFKA_TOPIC_REPLICATION_FACTOR"

echo "==> Building the application with Maven..."
mvn -B clean package

if [[ ! -s "$JAR_PATH" ]]; then
    echo "Error: expected application JAR was not created: $JAR_PATH" >&2
    exit 1
fi

echo "==> Checking the Flink cluster..."
if ! curl --silent --fail "$FLINK_WEB_URL/overview" >/dev/null; then
    echo "==> Flink cluster is not running. Starting the local cluster..."
    start-cluster.sh

    for attempt in $(seq 1 30); do
        if curl --silent --fail "$FLINK_WEB_URL/overview" >/dev/null; then
            break
        fi
        if [[ "$attempt" -eq 30 ]]; then
            echo "Error: Flink did not become available at $FLINK_WEB_URL." >&2
            echo "Inspect the logs under $FLINK_HOME/log." >&2
            exit 1
        fi
        sleep 1
    done
else
    echo "Flink cluster is already running."
fi

echo "==> Submitting the job to Flink..."
flink run -d -c "$MAIN_CLASS" "$JAR_PATH"

echo
echo "Application submitted."
echo "Flink Web UI: $FLINK_WEB_URL"
echo "TaskManager output logs: $FLINK_HOME/log/*taskexecutor*.out"
echo
echo "To follow the output, run:"
echo "  tail -f \"\$FLINK_HOME\"/log/*taskexecutor*.out"
echo
echo "To stop the Flink cluster, run:"
echo "  stop-cluster.sh"
