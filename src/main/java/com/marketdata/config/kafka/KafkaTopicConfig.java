package com.marketdata.config.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    private final KafkaTopicProperties properties;

    public KafkaTopicConfig(KafkaTopicProperties properties) {
        this.properties = properties;
    }

    @Bean
    public NewTopic normalizedTicksTopic() {
        // 16 Partitions allows linear parallel consumers mapped by instrument_token
        return TopicBuilder.name(properties.normalizedTicks())
                .partitions(16)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(172800000L)) // 48 Hours
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic candles1mTopic() {
        return TopicBuilder.name(properties.candles1m())
                .partitions(8)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic candles5mTopic() {
        // S1 is the producer of record for 5m candles (MultiTimeFrameAggregator); this
        // topic previously had no explicit @Bean here and relied on broker
        // auto-creation or another service creating it first (G19).
        return TopicBuilder.name(properties.candles5m())
                .partitions(8)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic candles15mTopic() {
        return TopicBuilder.name(properties.candles15m())
                .partitions(8)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic candlesCorrectedTopic() {
        // Lower expected volume than raw candle closes (only published on late-tick
        // correction), but same retention/compression profile since corrections carry
        // the same financial-data importance as the candles they amend.
        return TopicBuilder.name(properties.candlesCorrected())
                .partitions(4)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic qualityDlqTopic() {
        return TopicBuilder.name(properties.qualityDlq())
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(1209600000L)) // 14 Days
                .build();
    }

    @Bean
    public NewTopic systemEventsTopic() {
        return TopicBuilder.name(properties.systemEvents())
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(604800000L)) // 7 Days
                .build();
    }

    @Bean
    public NewTopic historicalArchiveTopic() {
        // Phase 7: source topic for the Flink -> Parquet -> Iceberg -> Garage data-lake
        // pipeline (flink-datalake/). Partitioned/keyed by canonical instrument id so a
        // single instrument's history always lands in one partition, matching the
        // canonical-partitioning strategy established in Phase 3. Longer retention than
        // the live topics since Flink consumption/compaction cadence is independent of
        // and slower than live ingestion; TimescaleDB remains the durable source of
        // record if this topic's retention is ever exceeded before Flink consumes it.
        return TopicBuilder.name(properties.historicalArchive())
                .partitions(8)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(1209600000L)) // 14 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic historicalArchiveDlqTopic() {
        return TopicBuilder.name(properties.historicalArchiveDlq())
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .build();
    }

    @Bean
    public NewTopic datasetManifestTopic() {
        // Task 1.12 (closes KI-05 for this topic): Capability I (Phase 3, Task 4.4)
        // dataset-ready/job-completed/job-failed manifest events previously relied on
        // broker auto-create defaults, unlike every other topic in this class. Explicit
        // partition count/retention from day one, matching the profile already used for
        // the sibling researchDatasetRevisionTopic (same low-to-moderate publication
        // volume -- one event per completed/failed backfill job, not per candle).
        return TopicBuilder.name(properties.datasetManifest())
                .partitions(4)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic researchDatasetRevisionTopic() {
        // Batch 5.4 (docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md section 7.1/7.3):
        // explicit partition count/retention from day one rather than relying on broker
        // auto-create defaults. Keyed by research_dataset_id so revision ordering for the same
        // dataset is preserved within a partition; partition count matches the other
        // low-to-moderate-volume historical topics (dataset-manifest-equivalent profile).
        return TopicBuilder.name(properties.researchDatasetRevision())
                .partitions(4)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic rollingOptionArchiveTopic() {
        // Batch 8 (closes KI-05-style gap for this topic): this source topic for the new
        // flink-datalake RollingOptionArchiveJob consumer (closes KI-50) previously had no
        // explicit @Bean here, unlike every other historical-archive topic in this class,
        // and relied on broker auto-create defaults. Keyed by rolling_series_id (see
        // RollingOptionOutboxDispatcher), so one series' chunks stay ordered relative to
        // each other within a partition. Lower expected volume than the exact-contract
        // historicalArchive topic (one series per configured underlying/expiry bucket,
        // not per instrument), so fewer partitions suffice.
        return TopicBuilder.name(properties.rollingOptionArchive())
                .partitions(4)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(1209600000L)) // 14 Days
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "snappy")
                .build();
    }

    @Bean
    public NewTopic rollingOptionArchiveDlqTopic() {
        return TopicBuilder.name(properties.rollingOptionArchiveDlq())
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(2592000000L)) // 30 Days
                .build();
    }
}