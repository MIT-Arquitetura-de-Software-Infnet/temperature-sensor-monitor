#!/usr/bin/env bash

export JAVA_HOME="/usr/lib/jvm/java-11-openjdk"

export FLINK_HOME="$HOME/opt/flink-1.20.6"

export KAFKA_HOME="$HOME/opt/kafka_2.13-3.9.2"

export PATH="$JAVA_HOME/bin:$FLINK_HOME/bin:$KAFKA_HOME/bin:$PATH"

