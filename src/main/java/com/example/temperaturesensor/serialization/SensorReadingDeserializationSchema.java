package com.example.temperaturesensor.serialization;

import com.example.temperaturesensor.model.SensorReading;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Converts a Kafka JSON message into a validated SensorReading. */
public class SensorReadingDeserializationSchema
        implements DeserializationSchema<SensorReading> {

    private static final long serialVersionUID = 1L;

    // ObjectMapper is created in open() on the TaskManager, not serialized
    // from the client that submits the job.
    private transient ObjectMapper objectMapper;

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public SensorReading deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            throw new IOException("Kafka message is empty");
        }

        try {
            JsonNode json = objectMapper.readTree(message);

            if (json == null || !json.isObject()) {
                throw new IOException("Sensor reading must be a JSON object");
            }

            JsonNode sensorIdNode = json.get("sensorId");
            JsonNode timestampNode = json.get("timestamp");
            JsonNode temperatureNode = json.get("temperature");

            if (sensorIdNode == null || !sensorIdNode.isTextual()
                    || sensorIdNode.asText().trim().isEmpty()) {
                throw new IOException("Field 'sensorId' must be a non-empty string");
            }

            if (timestampNode == null
                    || !timestampNode.isIntegralNumber()
                    || !timestampNode.canConvertToLong()) {
                throw new IOException("Field 'timestamp' must be an integer in milliseconds");
            }

            long timestamp = timestampNode.asLong();
            if (timestamp < 0) {
                throw new IOException("Field 'timestamp' cannot be negative");
            }

            if (temperatureNode == null || !temperatureNode.isNumber()) {
                throw new IOException("Field 'temperature' must be numeric");
            }

            double temperature = temperatureNode.asDouble();
            if (Double.isNaN(temperature) || Double.isInfinite(temperature)) {
                throw new IOException("Field 'temperature' must be finite");
            }

            return new SensorReading(
                    sensorIdNode.asText().trim(),
                    timestamp,
                    temperature);

        } catch (IOException exception) {
            throw new IOException(
                    "Could not deserialize sensor message: "
                            + new String(message, StandardCharsets.UTF_8),
                    exception);
        }
    }

    @Override
    public boolean isEndOfStream(SensorReading nextElement) {
        return false;
    }

    @Override
    public TypeInformation<SensorReading> getProducedType() {
        return TypeInformation.of(SensorReading.class);
    }
}
