package com.marketdata.publishing.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for finding D3: {@link FallbackDiskSpooler} must never swallow a
 * write failure -- it must propagate it as a {@link SpoolWriteException} and expose a
 * critical, queryable failure state, since this is the last durability path for an
 * event that already failed to publish to Kafka.
 */
class FallbackDiskSpoolerTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();

    @Test
    void normalWriteSucceedsAndIsDurablyPersisted() throws IOException {
        Path spoolDir = tempDir.resolve("spool-ok");
        FallbackDiskSpooler spooler = new FallbackDiskSpooler(spoolDir.toString(), objectMapper);

        spooler.spoolToFile(envelope());

        assertThat(spooler.lastWriteFailed()).isFalse();
        assertThat(spooler.totalSuccesses()).isEqualTo(1);
        try (var files = Files.list(spoolDir)) {
            assertThat(files.findFirst()).isPresent();
        }
    }

    @Test
    void writeFailurePropagatesAsSpoolWriteExceptionAndIsQueryable() throws IOException {
        FallbackDiskSpooler spooler = new FallbackDiskSpooler(tempDir.toString(), objectMapper);

        // Force the target spool file path to collide with a directory of the same name,
        // so FileOutputStream fails with an IOException -- simulating a disk/permission
        // failure without relying on platform-specific ACL manipulation.
        Path targetFile = tempDir.resolve("fallback-events-" + todaySuffix() + ".spool");
        Files.deleteIfExists(targetFile);
        Files.createDirectories(targetFile);

        assertThatThrownBy(() -> spooler.spoolToFile(envelope()))
                .isInstanceOf(SpoolWriteException.class);

        assertThat(spooler.lastWriteFailed()).isTrue();
        assertThat(spooler.totalFailures()).isEqualTo(1);
        assertThat(spooler.consecutiveFailures()).isEqualTo(1);
        assertThat(spooler.lastFailureDetail()).isNotNull();

        Files.delete(targetFile);
    }

    @Test
    void successAfterFailureResetsConsecutiveFailureCount() throws IOException {
        Path spoolDir = tempDir.resolve("spool-recover");
        FallbackDiskSpooler spooler = new FallbackDiskSpooler(spoolDir.toString(), objectMapper);

        Path targetFile = spoolDir.resolve("fallback-events-" + todaySuffix() + ".spool");
        Files.deleteIfExists(targetFile);
        Files.createDirectories(targetFile);
        assertThatThrownBy(() -> spooler.spoolToFile(envelope())).isInstanceOf(SpoolWriteException.class);
        assertThat(spooler.consecutiveFailures()).isEqualTo(1);

        Files.delete(targetFile);
        spooler.spoolToFile(envelope());

        assertThat(spooler.lastWriteFailed()).isFalse();
        assertThat(spooler.consecutiveFailures()).isEqualTo(0);
        assertThat(spooler.totalFailures()).isEqualTo(1);
        assertThat(spooler.totalSuccesses()).isEqualTo(1);
    }

    private static String todaySuffix() {
        return java.time.LocalDate.now().format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
    }

    private MarketEventEnvelope<NormalizedTick> envelope() {
        NormalizedTick tick = NormalizedTick.withoutDepth(
                12345L,
                Instant.now(),
                BigDecimal.valueOf(101.5),
                10,
                1000L,
                BigDecimal.valueOf(100.9),
                null,
                null,
                null,
                Instant.now(),
                TimestampSource.EXCHANGE_WIRE
        );
        EventMetadata metadata = EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "test-instance");
        return new MarketEventEnvelope<>(metadata, tick);
    }
}
