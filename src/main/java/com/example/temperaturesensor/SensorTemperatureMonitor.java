package com.example.temperaturesensor;

import com.example.temperaturesensor.aggregation.TemperatureAverageAggregator;
import com.example.temperaturesensor.aggregation.WindowAverageProcessFunction;
import com.example.temperaturesensor.model.SensorReading;
import com.example.temperaturesensor.model.WindowAverage;
import com.example.temperaturesensor.serialization.SensorReadingDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Reads sensor events from Kafka, computes five-minute event-time averages,
 * prints all averages, flags averages above the temperature threshold, and
 * prints events that arrive after their windows' allowed-lateness period.
 */
public final class SensorTemperatureMonitor {

    private static final long WINDOW_SIZE_MINUTES = 5L;
    private static final long OUT_OF_ORDERNESS_SECONDS = 10L;
    private static final long ALLOWED_LATENESS_SECONDS = 60L;
    private static final long IDLE_PARTITION_MINUTES = 1L;
    private static final double ALERT_THRESHOLD_CELSIUS = 80.0;

    private static final OutputTag<SensorReading> TOO_LATE_READINGS =
            new OutputTag<SensorReading>("too-late-readings") { };

    private SensorTemperatureMonitor() {
        // Utility class; do not instantiate.
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = environmentVariable(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = environmentVariable(
                "KAFKA_TOPIC", "sensor-readings");
        String groupId = environmentVariable(
                "KAFKA_GROUP_ID", "temperature-sensor-monitor");
        int parallelism = positiveIntegerEnvironmentVariable(
                "FLINK_PARALLELISM", 1);

        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(parallelism);

        KafkaSource<SensorReading> kafkaSource = KafkaSource
                .<SensorReading>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SensorReadingDeserializationSchema())
                .build();

        WatermarkStrategy<SensorReading> watermarkStrategy =
                WatermarkStrategy
                        .<SensorReading>forBoundedOutOfOrderness(
                                Duration.ofSeconds(OUT_OF_ORDERNESS_SECONDS))
                        .withTimestampAssigner(
                                (reading, kafkaTimestamp) -> reading.getTimestamp())
                        .withIdleness(Duration.ofMinutes(IDLE_PARTITION_MINUTES));

        DataStream<SensorReading> readings = environment
                .fromSource(kafkaSource, watermarkStrategy, "Kafka sensor readings")
                .name("Deserialize and timestamp sensor readings");

        SingleOutputStreamOperator<WindowAverage> windowAverages = readings
                .keyBy(SensorReading::getSensorId)
                .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_SIZE_MINUTES)))
                .allowedLateness(Time.seconds(ALLOWED_LATENESS_SECONDS))
                .sideOutputLateData(TOO_LATE_READINGS)
                .aggregate(
                        new TemperatureAverageAggregator(),
                        new WindowAverageProcessFunction())
                .name("Five-minute average per sensor");

        // Diagnostic branch: print every completed or revised window average.
        windowAverages
                .map(WindowAverage::toString)
                .name("Format window averages")
                .print("Window averages");

        // Alert branch: only averages strictly greater than 80 degrees Celsius.
        windowAverages
                .filter(result -> result.getAverageTemperature() > ALERT_THRESHOLD_CELSIUS)
                .map(result -> "TEMPERATURE ALERT: " + result)
                .name("Detect high average temperatures")
                .print("Temperature alerts");

        // This side output contains events arriving after allowed lateness expired.
        DataStream<SensorReading> tooLateReadings =
                windowAverages.getSideOutput(TOO_LATE_READINGS);

        tooLateReadings
                .map(reading -> "TOO LATE: " + reading)
                .name("Format too-late readings")
                .print("Late readings");

        environment.execute("Temperature Sensor Monitor");
    }

    private static String environmentVariable(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.trim().isEmpty() ? defaultValue : value.trim();
    }

    private static int positiveIntegerEnvironmentVariable(String name, int defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }

        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed <= 0) {
                throw new IllegalArgumentException(
                        name + " must be a positive integer, but was: " + value);
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    name + " must be a positive integer, but was: " + value,
                    exception);
        }
    }
}
