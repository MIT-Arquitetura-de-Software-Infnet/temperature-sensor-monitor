package com.example.temperaturesensor.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.Locale;

/**
 * Average temperature for one sensor and one event-time window.
 *
 * windowStart is inclusive; windowEnd is exclusive.
 */
public class WindowAverage implements Serializable {

    private static final long serialVersionUID = 1L;

    private String sensorId;
    private long windowStart;
    private long windowEnd;
    private double averageTemperature;
    private long readingCount;

    public WindowAverage() {
        // Required by Flink's POJO serializer.
    }

    public WindowAverage(
            String sensorId,
            long windowStart,
            long windowEnd,
            double averageTemperature,
            long readingCount) {
        this.sensorId = sensorId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.averageTemperature = averageTemperature;
        this.readingCount = readingCount;
    }

    public String getSensorId() {
        return sensorId;
    }

    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public double getAverageTemperature() {
        return averageTemperature;
    }

    public void setAverageTemperature(double averageTemperature) {
        this.averageTemperature = averageTemperature;
    }

    public long getReadingCount() {
        return readingCount;
    }

    public void setReadingCount(long readingCount) {
        this.readingCount = readingCount;
    }

    @Override
    public String toString() {
        return String.format(
                Locale.ROOT,
                "sensor=%s window=[%s, %s) average=%.2f°C readings=%d",
                sensorId,
                Instant.ofEpochMilli(windowStart),
                Instant.ofEpochMilli(windowEnd),
                averageTemperature,
                readingCount);
    }
}
