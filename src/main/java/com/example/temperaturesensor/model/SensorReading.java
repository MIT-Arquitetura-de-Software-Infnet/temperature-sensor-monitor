package com.example.temperaturesensor.model;

import java.io.Serializable;

/**
 * One temperature measurement produced by a sensor.
 *
 * The public no-argument constructor and bean accessors make this class
 * compatible with Flink's POJO type extraction and serialization.
 */
public class SensorReading implements Serializable {

    private static final long serialVersionUID = 1L;

    private String sensorId;
    private long timestamp;
    private double temperature;

    public SensorReading() {
        // Required by Flink's POJO serializer.
    }

    public SensorReading(String sensorId, long timestamp, double temperature) {
        this.sensorId = sensorId;
        this.timestamp = timestamp;
        this.temperature = temperature;
    }

    public String getSensorId() {
        return sensorId;
    }

    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }

    /** Event timestamp in milliseconds since the Unix epoch. */
    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public double getTemperature() {
        return temperature;
    }

    public void setTemperature(double temperature) {
        this.temperature = temperature;
    }

    @Override
    public String toString() {
        return "SensorReading{" +
                "sensorId='" + sensorId + '\'' +
                ", timestamp=" + timestamp +
                ", temperature=" + temperature +
                '}';
    }
}
