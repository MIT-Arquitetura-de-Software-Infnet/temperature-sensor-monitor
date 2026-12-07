package com.example.temperaturesensor.aggregation;

import com.example.temperaturesensor.model.WindowAverage;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.Iterator;

/** Adds the keyed sensor ID and event-time window boundaries to the aggregate. */
public class WindowAverageProcessFunction
        extends ProcessWindowFunction<
                Tuple2<Double, Long>,
                WindowAverage,
                String,
                TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(
            String sensorId,
            Context context,
            Iterable<Tuple2<Double, Long>> aggregates,
            Collector<WindowAverage> out) {

        Iterator<Tuple2<Double, Long>> iterator = aggregates.iterator();
        if (!iterator.hasNext()) {
            return;
        }

        Tuple2<Double, Long> aggregate = iterator.next();
        double temperatureSum = aggregate.f0;
        long readingCount = aggregate.f1;

        if (readingCount == 0L) {
            return;
        }

        double average = temperatureSum / readingCount;

        out.collect(new WindowAverage(
                sensorId,
                context.window().getStart(),
                context.window().getEnd(),
                average,
                readingCount));
    }
}
