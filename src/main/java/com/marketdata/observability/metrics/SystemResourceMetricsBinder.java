package com.marketdata.observability.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;

@Component
public class SystemResourceMetricsBinder implements MeterBinder {

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder(MetricConstants.SYSTEM_MEMORY_PRESSURE, this, SystemResourceMetricsBinder::calculateMemoryPressure)
                .description("Ratio of JVM allocated heap to maximum configured heap")
                .register(registry);
    }

    private double calculateMemoryPressure() {
        Runtime runtime = Runtime.getRuntime();
        long max = runtime.maxMemory();
        long total = runtime.totalMemory();
        long free = runtime.freeMemory();
        long used = total - free;
        return (double) used / max;
    }
}