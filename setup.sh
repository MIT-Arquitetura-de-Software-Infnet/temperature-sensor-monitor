#!/usr/bin/env bash

pacman -Sy jdk11-openjdk maven

mkdir -p $HOME/opt/
cd ~/opt

curl -fLO https://dlcdn.apache.org/flink/flink-1.20.6/flink-1.20.6-bin-scala_2.12.tgz
tar -xzf flink-1.20.6-bin-scala_2.12.tgz

curl -fLO https://archive.apache.org/dist/kafka/3.9.2/kafka_2.13-3.9.2.tgz
tar -xzf kafka_2.13-3.9.2.tgz

FLINK_HOME="$HOME/opt/flink-1.20.6"
KAFKA_HOME="$HOME/opt/kafka_2.13-3.9.2"
export PATH="$FLINK_HOME/bin:$KAFKA_HOME/bin:$PATH"
