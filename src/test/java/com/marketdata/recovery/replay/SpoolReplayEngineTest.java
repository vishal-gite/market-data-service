package com.marketdata.recovery.replay;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.persistence.batch.TickBatchBuffer;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.persistence.writer.AsyncTimescaleBatchWriter;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SpoolReplayEngineTest {

    @TempDir
    Path tempDir;

    @Test
    void replaysPersistedDatabaseSpoolToRepositoryAndRemovesReplayedFile() throws Exception {
        Path dbSpool = tempDir.resolve("db-spool");
        Path emergencySpool = tempDir.resolve("emergency-spool");
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
        TickEntity tick = new TickEntity(
                Instant.parse("2026-11-08T10:00:00Z"), 456L, new BigDecimal("45.67"),
                2, 30L, new BigDecimal("45.50"), null, null, null, null
        );
        AsyncTimescaleBatchWriter writer = new AsyncTimescaleBatchWriter(
                new TickBatchBuffer(10, 10), repository, mock(MarketDataMetricsFacade.class),
                mock(CheckpointManager.class), Runnable::run, objectMapper, dbSpool.toString(), emergencySpool.toString()
        );
        assertTrue(writer.spoolBatchToDisk(List.of(tick)));
        Path spoolFile;
        try (var files = Files.list(dbSpool)) {
            spoolFile = files.filter(path -> path.toString().endsWith(".spool")).findFirst().orElseThrow();
        }

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        when(repository.batchInsertTicks(anyCollection())).thenReturn(1);
        PublisherCircuitBreaker breaker = new PublisherCircuitBreaker(3, 1000, Clock.systemUTC());
        SpoolReplayEngine replayEngine = new SpoolReplayEngine(
                tempDir.resolve("kafka-spool").toString(),
                dbSpool.toString(),
                emergencySpool.toString(),
                objectMapper,
                kafkaTemplate,
                breaker,
                new KafkaTopicProperties("ticks", "1m", "dlq", "events"),
                repository
        );

        SpoolReplayResult replayResult = replayEngine.replayAllSpooledFiles(true);

        assertEquals(1, replayResult.eventsReplayed());
        assertEquals(0, replayResult.failedEvents());
        assertFalse(Files.exists(spoolFile));
        verify(repository).batchInsertTicks(anyCollection());
    }
}
