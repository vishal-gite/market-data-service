package com.marketdata.config.kafka;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "marketdata.topics")
public record KafkaTopicProperties(
        @NotBlank String normalizedTicks,
        @NotBlank String candles1m,
        String candles5m,
        String candles15m,
        String candlesCorrected,
        @NotBlank String qualityDlq,
        @NotBlank String systemEvents,
        String historicalArchive,
        String historicalArchiveDlq
) {
    @ConstructorBinding
    public KafkaTopicProperties {
        if (candles5m == null || candles5m.isBlank()) {
            candles5m = "marketdata.candles.5m";
        }
        if (candles15m == null || candles15m.isBlank()) {
            candles15m = "marketdata.candles.15m";
        }
        if (candlesCorrected == null || candlesCorrected.isBlank()) {
            candlesCorrected = "marketdata.candles.corrected";
        }
        // Phase 7: Kafka historical/archive topic feeding the Flink -> Parquet ->
        // Iceberg -> Garage data-lake pipeline (flink-datalake/). Defaulted so this
        // property is not a hard requirement for environments not yet running Phase 7.
        if (historicalArchive == null || historicalArchive.isBlank()) {
            historicalArchive = "marketdata.historical.archive";
        }
        if (historicalArchiveDlq == null || historicalArchiveDlq.isBlank()) {
            historicalArchiveDlq = "marketdata.historical.archive.dlq";
        }
    }

    public KafkaTopicProperties(
            String normalizedTicks,
            String candles1m,
            String qualityDlq,
            String systemEvents
    ) {
        this(
                normalizedTicks,
                candles1m,
                "marketdata.candles.5m",
                "marketdata.candles.15m",
                "marketdata.candles.corrected",
                qualityDlq,
                systemEvents,
                "marketdata.historical.archive",
                "marketdata.historical.archive.dlq"
        );
    }
}