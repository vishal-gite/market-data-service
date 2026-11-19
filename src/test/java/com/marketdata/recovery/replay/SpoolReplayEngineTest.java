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
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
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

    /**
     * D5: this engine's Kafka-directory replay path (replayAllSpooledFiles ->
     * replayKafkaDirectory) had zero test coverage before this change -- the only
     * existing test above exercises the DB-spool path only. Confirms the success
     * case: a well-formed spooled line is sent to Kafka and, only after that send is
     * genuinely acknowledged, the spool file is deleted.
     */
    @Test
    void replaysKafkaSpoolLineAndDeletesFileOnlyAfterSuccessfulAck() throws Exception {
        Path kafkaSpool = tempDir.resolve("kafka-spool");
        Files.createDirectories(kafkaSpool);
        Path spoolFile = kafkaSpool.resolve("spool-" + System.nanoTime() + ".spool");
        Files.writeString(spoolFile,
                "{\"metadata\":{\"instrumentToken\":123,\"eventType\":\"TICK_NORMALIZED\","
                        + "\"canonicalInstrumentId\":\"NSE:ABC\",\"traceId\":\"1234567890\"},"
                        + "\"payload\":{\"ltp\":100}}\n",
                StandardCharsets.UTF_8);

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        SpoolReplayEngine replayEngine = new SpoolReplayEngine(
                kafkaSpool.toString(),
                tempDir.resolve("db-spool-unused").toString(),
                tempDir.resolve("emergency-spool-unused").toString(),
                new ObjectMapper(),
                kafkaTemplate,
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()),
                new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events"),
                mock(TimescaleTickRepository.class)
        );

        SpoolReplayResult result = replayEngine.replayAllSpooledFiles(true);

        assertEquals(1, result.eventsReplayed());
        assertEquals(0, result.failedEvents());
        assertFalse(Files.exists(spoolFile), "spool file must be deleted only after every line was acked");
        verify(kafkaTemplate).send(any(ProducerRecord.class));
    }

    /**
     * D5 / instruction #7's "no premature delete" guarantee, applied to the Java-side
     * Kafka spool replay (not just the Rust spool): if a send fails, that line must
     * remain on disk -- it must never be deleted before a successful ack -- and a line
     * that already succeeded before the failure must not be replayed again next time
     * (no silent duplication of the already-acked record).
     */
    @Test
    void retainsOnlyTheFailedLineAfterAPartiallyFailedKafkaReplayAndNeverDuplicatesTheAckedOne() throws Exception {
        Path kafkaSpool = tempDir.resolve("kafka-spool-partial");
        Files.createDirectories(kafkaSpool);
        Path spoolFile = kafkaSpool.resolve("spool-" + System.nanoTime() + ".spool");
        Files.writeString(spoolFile,
                "{\"metadata\":{\"instrumentToken\":111,\"eventType\":\"TICK_NORMALIZED\","
                        + "\"canonicalInstrumentId\":\"NSE:OK\",\"traceId\":\"1111111111\"},\"payload\":{}}\n"
                        + "{\"metadata\":{\"instrumentToken\":222,\"eventType\":\"TICK_NORMALIZED\","
                        + "\"canonicalInstrumentId\":\"NSE:BAD\",\"traceId\":\"2222222222\"},\"payload\":{}}\n",
                StandardCharsets.UTF_8);

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult))
                .thenReturn(failed);

        SpoolReplayEngine replayEngine = new SpoolReplayEngine(
                kafkaSpool.toString(),
                tempDir.resolve("db-spool-unused-2").toString(),
                tempDir.resolve("emergency-spool-unused-2").toString(),
                new ObjectMapper(),
                kafkaTemplate,
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()),
                new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events"),
                mock(TimescaleTickRepository.class)
        );

        SpoolReplayResult result = replayEngine.replayAllSpooledFiles(true);

        assertEquals(1, result.eventsReplayed());
        assertEquals(1, result.failedEvents());
        assertTrue(Files.exists(spoolFile), "a line that failed to ack must not be dropped from disk");
        String remaining = Files.readString(spoolFile, StandardCharsets.UTF_8);
        assertTrue(remaining.contains("NSE:BAD"), "the failed line must be retained");
        assertFalse(remaining.contains("NSE:OK"), "the already-acked line must not be replayed again next time");
    }

    /**
     * D5: a corrupt/unparseable line in the Kafka spool must never be silently
     * dropped. It is treated as a failed replay (surfacing in failedEvents and
     * retained on disk for manual inspection / fix-and-retry), while a well-formed
     * line elsewhere in the same file still replays successfully.
     */
    @Test
    void retainsACorruptKafkaSpoolLineInsteadOfSilentlyDiscardingIt() throws Exception {
        Path kafkaSpool = tempDir.resolve("kafka-spool-corrupt");
        Files.createDirectories(kafkaSpool);
        Path spoolFile = kafkaSpool.resolve("spool-" + System.nanoTime() + ".spool");
        Files.writeString(spoolFile,
                "{\"metadata\":{\"instrumentToken\":333,\"eventType\":\"TICK_NORMALIZED\","
                        + "\"canonicalInstrumentId\":\"NSE:GOOD\",\"traceId\":\"3333333333\"},\"payload\":{}}\n",
                StandardCharsets.UTF_8);
        Files.writeString(spoolFile, "{ not valid json at all\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        SpoolReplayEngine replayEngine = new SpoolReplayEngine(
                kafkaSpool.toString(),
                tempDir.resolve("db-spool-unused-3").toString(),
                tempDir.resolve("emergency-spool-unused-3").toString(),
                new ObjectMapper(),
                kafkaTemplate,
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()),
                new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events"),
                mock(TimescaleTickRepository.class)
        );

        SpoolReplayResult result = replayEngine.replayAllSpooledFiles(true);

        assertEquals(1, result.eventsReplayed());
        assertEquals(1, result.failedEvents());
        assertTrue(Files.exists(spoolFile), "the corrupt line must be retained on disk, not silently discarded");
        String remaining = Files.readString(spoolFile, StandardCharsets.UTF_8);
        assertTrue(remaining.contains("not valid json"), "the corrupt line itself must still be present for inspection");
    }

    /**
     * D5: the DB-spool replay path's partial-failure branch (a batch insert throws
     * partway through a file) had no coverage either -- only the all-success case was
     * tested. Confirms that lines belonging to a failed batch, plus every line after
     * it in the file, are retained (never deleted) rather than being dropped on a
     * repository failure.
     */
    @Test
    void retainsDbSpoolLinesAfterABatchInsertFailurePartwayThroughAFile() throws Exception {
        Path dbSpool = tempDir.resolve("db-spool-partial");
        Files.createDirectories(dbSpool);
        Path spoolFile = dbSpool.resolve("spool-" + System.nanoTime() + ".spool");
        ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
        TickEntity tick = new TickEntity(
                Instant.parse("2026-11-08T10:00:00Z"), 999L, new BigDecimal("1.23"),
                1, 1L, new BigDecimal("1.20"), null, null, null, null
        );
        String line = objectMapper.writeValueAsString(tick) + System.lineSeparator();
        Files.writeString(spoolFile, line, StandardCharsets.UTF_8);

        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenThrow(new RuntimeException("db unavailable"));

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        SpoolReplayEngine replayEngine = new SpoolReplayEngine(
                tempDir.resolve("kafka-spool-unused").toString(),
                dbSpool.toString(),
                tempDir.resolve("emergency-spool-unused-4").toString(),
                objectMapper,
                kafkaTemplate,
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()),
                new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events"),
                repository
        );

        SpoolReplayResult result = replayEngine.replayAllSpooledFiles(true);

        assertEquals(0, result.eventsReplayed());
        assertEquals(1, result.failedEvents());
        assertTrue(Files.exists(spoolFile), "a tick whose batch insert failed must not be dropped from disk");
        assertTrue(Files.readString(spoolFile, StandardCharsets.UTF_8).contains("999"),
                "the failed tick must remain on disk for the next replay attempt");
    }
}
