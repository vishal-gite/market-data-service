package com.marketdata.config.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Task 1.12 (closes KI-05 for the dataset-manifest topic): verifies {@code
 * marketdata.historical.dataset-manifest} now has an explicit {@link NewTopic} bean with
 * deliberate partition/retention/compression configuration, rather than relying on broker
 * auto-create defaults as every other topic in this class already does not.
 */
class KafkaTopicConfigTest {

    private final KafkaTopicProperties properties =
            new KafkaTopicProperties("normalized", "1m", "dlq", "events");
    private final KafkaTopicConfig config = new KafkaTopicConfig(properties);

    @Test
    void datasetManifestTopicHasExplicitProvisioningRatherThanAutoCreateDefaults() {
        NewTopic topic = config.datasetManifestTopic();

        assertEquals("marketdata.historical.dataset-manifest", topic.name());
        assertEquals(4, topic.numPartitions());
        assertEquals((short) 1, topic.replicationFactor());
        assertEquals("snappy", topic.configs().get("compression.type"));
    }

    @Test
    void researchDatasetRevisionTopicRemainsExplicitlyProvisioned() {
        NewTopic topic = config.researchDatasetRevisionTopic();

        assertEquals("marketdata.historical.research-dataset-revision", topic.name());
        assertEquals(4, topic.numPartitions());
        assertEquals((short) 1, topic.replicationFactor());
    }

    @Test
    void rollingOptionArchiveTopicHasExplicitProvisioningRatherThanAutoCreateDefaults() {
        // Batch 8: previously had no explicit @Bean here, unlike every other
        // historical-archive topic in this class, and relied on broker auto-create defaults.
        NewTopic topic = config.rollingOptionArchiveTopic();

        assertEquals("marketdata.historical.rolling-option-archive", topic.name());
        assertEquals(4, topic.numPartitions());
        assertEquals((short) 1, topic.replicationFactor());
        assertEquals("snappy", topic.configs().get("compression.type"));
    }

    @Test
    void rollingOptionArchiveDlqTopicIsExplicitlyProvisioned() {
        NewTopic topic = config.rollingOptionArchiveDlqTopic();

        assertEquals("marketdata.historical.rolling-option-archive.dlq", topic.name());
        assertEquals(3, topic.numPartitions());
        assertEquals((short) 1, topic.replicationFactor());
    }
}
