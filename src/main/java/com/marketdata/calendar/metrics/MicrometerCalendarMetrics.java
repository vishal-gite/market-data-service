package com.marketdata.calendar.metrics;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class MicrometerCalendarMetrics implements CalendarMetricsRecorder {

    private final MeterRegistry registry;

    public MicrometerCalendarMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void recordStateTransition(MarketSegment segment, MarketSessionState newState) {
        registry.counter("marketdata.calendar.state.transitions",
                "segment", segment.name(),
                "state", newState.name()
        ).increment();
    }
}