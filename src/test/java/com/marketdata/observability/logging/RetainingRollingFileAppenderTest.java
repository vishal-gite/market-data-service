package com.marketdata.observability.logging;

import org.junit.jupiter.api.Test;
import ch.qos.logback.core.rolling.RollingPolicy;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.rolling.SizeAndTimeBasedRollingPolicy;
import ch.qos.logback.core.util.FileSize;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.zip.GZIPInputStream;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RetainingRollingFileAppenderTest {

    @Test
    void sizeRolloverCompressesJsonLinesWithoutDroppingRecords() throws Exception {
        Path directory = Files.createTempDirectory("s1-log-rollover");
        LoggerContext context = new LoggerContext();
        RetainingRollingFileAppender<ILoggingEvent> appender = new RetainingRollingFileAppender<>();
        appender.setContext(context);
        appender.setArchiveDirectory(directory.toString());
        appender.setServiceName("S1");
        appender.setMaxArchiveFiles(10);

        SizeAndTimeBasedRollingPolicy<ILoggingEvent> policy = new SizeAndTimeBasedRollingPolicy<>();
        policy.setContext(context);
        policy.setParent(appender);
        policy.setFileNamePattern(directory.resolve("S1-%d{yyyy-MM-dd}.%i.jsonl").toString());
        policy.setMaxFileSize(FileSize.valueOf("1KB"));
        policy.setMaxHistory(10);
        policy.start();
        appender.setRollingPolicy(policy);
        appender.setTriggeringPolicy(policy);
        appender.setEncoder(new JsonLinesEncoder());
        appender.start();

        for (int index = 0; index < 6; index++) {
            LoggingEvent event = new LoggingEvent();
            event.setLevel(Level.INFO);
            event.setLoggerName("rotation-test");
            event.setMessage("x".repeat(700));
            event.setTimeStamp(System.currentTimeMillis());
            event.setMDCPropertyMap(Map.of("traceId", "1234567890", "index", String.valueOf(index)));
            appender.doAppend(event);
        }
        appender.stop();
        policy.stop();
        context.stop();

        ObjectMapper objectMapper = new ObjectMapper();
        List<JsonNode> records = new java.util.ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.filter(path -> path.getFileName().toString().startsWith("S1-")).toList()) {
                if (file.getFileName().toString().endsWith(".jsonl.gz")) {
                    try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                            new GZIPInputStream(Files.newInputStream(file)), StandardCharsets.UTF_8))) {
                        reader.lines().forEach(line -> records.add(readJson(objectMapper, line)));
                    }
                } else if (file.getFileName().toString().endsWith(".jsonl")) {
                    Files.readAllLines(file, StandardCharsets.UTF_8)
                            .forEach(line -> records.add(readJson(objectMapper, line)));
                }
            }
        }
        long archiveCount;
        try (Stream<Path> files = Files.list(directory)) {
            archiveCount = files.filter(path -> path.getFileName().toString().endsWith(".jsonl.gz")).count();
        }
        assertTrue(archiveCount <= 10);
        assertEquals(6, records.size());
        assertTrue(records.stream().allMatch(record -> "1234567890".equals(record.path("traceId").asText())));
    }

    @Test
    void prunesOldArchivesWithoutTouchingOtherServicesOrTheActiveFile() throws Exception {
        Path directory = Files.createTempDirectory("s1-log-retention");
        RetainingRollingFileAppender<Object> appender = new RetainingRollingFileAppender<>();
        appender.setArchiveDirectory(directory.toString());
        appender.setServiceName("S1");
        appender.setMaxArchiveFiles(10);

        for (int index = 0; index < 12; index++) {
            Path archive = Files.createFile(directory.resolve("S1-2026-11-12." + index + ".jsonl.gz"));
            Files.setLastModifiedTime(archive, FileTime.fromMillis(index + 1L));
        }
        Path active = Files.createFile(directory.resolve("S1-2026-11-13.0.jsonl"));
        RollingPolicy rollingPolicy = mock(RollingPolicy.class);
        when(rollingPolicy.getActiveFileName()).thenReturn(active.toString());
        appender.setRollingPolicy(rollingPolicy);
        Path otherService = Files.createFile(directory.resolve("S2-2026-11-12.99.jsonl.gz"));
        Path uncompressed = Files.writeString(
                directory.resolve("S1-2026-11-12.12.jsonl"), "{\"traceId\":\"1234567890\"}\n"
        );

        appender.compressRotatedFiles();
        appender.pruneArchives();

        try (Stream<Path> files = Files.list(directory)) {
            List<String> names = files.map(path -> path.getFileName().toString()).toList();
            assertEquals(11, names.stream().filter(name -> name.startsWith("S1-")).count());
            assertTrue(names.contains(active.getFileName().toString()));
            assertTrue(names.contains(otherService.getFileName().toString()));
            assertTrue(names.contains("S1-2026-11-12.3.jsonl.gz"));
            assertTrue(names.contains("S1-2026-11-12.11.jsonl.gz"));
            assertTrue(names.contains("S1-2026-11-12.12.jsonl.gz"));
            assertTrue(!names.contains("S1-2026-11-12.1.jsonl.gz"));
            assertTrue(!Files.exists(uncompressed));
        }
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(new GZIPInputStream(
                Files.newInputStream(directory.resolve("S1-2026-11-12.12.jsonl.gz")))))) {
            assertEquals("{\"traceId\":\"1234567890\"}", reader.readLine());
        }
    }

    private JsonNode readJson(ObjectMapper objectMapper, String line) {
        try {
            return objectMapper.readTree(line);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
