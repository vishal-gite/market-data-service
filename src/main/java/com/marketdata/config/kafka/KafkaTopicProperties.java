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
        String historicalArchiveDlq,
        String datasetManifest,
        String researchDatasetRevision,
        String rollingOptionArchive,
        String rollingOptionArchiveDlq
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
        // Capability I (Phase 3, Task 4.4): dataset-ready/job-completed/job-failed manifest
        // events, per docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md. Defaulted so this property
        // is not a hard requirement for environments not yet consuming the S2/S3 contract.
        if (datasetManifest == null || datasetManifest.isBlank()) {
            datasetManifest = "marketdata.historical.dataset-manifest";
        }
        // Batch 5.4: research-dataset-revision publication/discovery events, per
        // docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md section 7.1.
        if (researchDatasetRevision == null || researchDatasetRevision.isBlank()) {
            researchDatasetRevision = "marketdata.historical.research-dataset-revision";
        }
        // Batch 4 (Task 2.2/2.4): dedicated archive topic for Dhan ATM-relative rolling-option
        // series -- deliberately NOT reusing historicalArchive, since RollingOptionArchiveEvent
        // is a structurally distinct payload (no canonical instrument identity) that downstream
        // consumers must be able to route/parse differently from exact-contract candle archives.
        if (rollingOptionArchive == null || rollingOptionArchive.isBlank()) {
            rollingOptionArchive = "marketdata.historical.rolling-option-archive";
        }
        // Batch 8: dead-letter topic for the new flink-datalake RollingOptionArchiveJob
        // consumer (closes KI-50) -- mirrors historicalArchiveDlq's naming convention.
        if (rollingOptionArchiveDlq == null || rollingOptionArchiveDlq.isBlank()) {
            rollingOptionArchiveDlq = "marketdata.historical.rolling-option-archive.dlq";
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
                "marketdata.historical.archive.dlq",
                "marketdata.historical.dataset-manifest",
                "marketdata.historical.research-dataset-revision",
                "marketdata.historical.rolling-option-archive",
                "marketdata.historical.rolling-option-archive.dlq"
        );
    }
}