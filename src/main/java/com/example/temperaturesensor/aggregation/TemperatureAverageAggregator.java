package com.example.temperaturesensor.aggregation;

import com.example.temperaturesensor.model.SensorReading;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;

/**
 * Incrementally accumulates (temperature sum, number of readings).
 *
 * Keeping only these two numbers is cheaper than retaining every event in a
 * window. The ProcessWindowFunction adds the sensor ID and window boundaries.
 */
public class TemperatureAverageAggregator
        implements AggregateFunction<
                SensorReading,
                Tuple2<Double, Long>,
                Tuple2<Double, Long>> {

    private static final long serialVersionUID = 1L;

    @Override
    public Tuple2<Double, Long> createAccumulator() {
        return Tuple2.of(0.0, 0L);
    }

    @Override
    public Tuple2<Double, Long> add(
            SensorReading reading,
            Tuple2<Double, Long> accumulator) {
        return Tuple2.of(
                accumulator.f0 + reading.getTemperature(),
                accumulator.f1 + 1L);
    }

    @Override
    public Tuple2<Double, Long> getResult(Tuple2<Double, Long> accumulator) {
        // Keep sum and count so the window function can also report the count.
        return Tuple2.of(accumulator.f0, accumulator.f1);
    }

    @Override
    public Tuple2<Double, Long> merge(
            Tuple2<Double, Long> left,
            Tuple2<Double, Long> right) {
        return Tuple2.of(
                left.f0 + right.f0,
                left.f1 + right.f1);
    }
}
