#!/usr/bin/env bash

set -Eeuo pipefail

OPT_DIR="$HOME/opt"

FLINK_VERSION="1.20.6"
KAFKA_VERSION="3.9.2"

mkdir -p "$OPT_DIR"

download_and_extract() {
    local url="$1"
    local archive="$2"
    local directory="$3"

    if [[ -d "$OPT_DIR/$directory" ]]; then
        echo "$directory already installed. Skipping."
        return
    fi

    echo "Downloading $archive..."

    curl -fL --retry 3 \
        -o "$OPT_DIR/$archive" \
        "$url"

    echo "Extracting $archive..."

    tar -xzf "$OPT_DIR/$archive" -C "$OPT_DIR"

    rm "$OPT_DIR/$archive"
}

download_and_extract \
    "https://dlcdn.apache.org/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_2.12.tgz" \
    "flink-${FLINK_VERSION}.tgz" \
    "flink-${FLINK_VERSION}"

download_and_extract \
    "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz" \
    "kafka-${KAFKA_VERSION}.tgz" \
    "kafka_2.13-${KAFKA_VERSION}"

echo
echo "Installation completed."
echo "Remember to source ./env.sh to configure your environment."

