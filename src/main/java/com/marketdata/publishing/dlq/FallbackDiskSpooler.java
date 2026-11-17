package com.marketdata.publishing.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

@Component
public class FallbackDiskSpooler {

    private static final Logger log = LoggerFactory.getLogger(FallbackDiskSpooler.class);

    private final Path spoolDirectory;
    private final ObjectMapper objectMapper;

    public FallbackDiskSpooler(
            @Value("${marketdata.publishing.fallback-spool-dir:/tmp/marketdata-spool}") String spoolDir,
            ObjectMapper objectMapper
    ) throws IOException {
        this.spoolDirectory = Paths.get(spoolDir);
        this.objectMapper = objectMapper;
        Files.createDirectories(this.spoolDirectory);
    }

    public synchronized <T> void spoolToFile(MarketEventEnvelope<T> envelope) {
        String dateSuffix = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        Path targetFile = spoolDirectory.resolve("fallback-events-" + dateSuffix + ".spool");

        try (BufferedWriter writer = new BufferedWriter(new FileWriter(targetFile.toFile(), true))) {
            String json = objectMapper.writeValueAsString(envelope);
            writer.write(json);
            writer.newLine();
        } catch (IOException e) {
            log.error("FATAL: Failed to append event to emergency fallback disk spool!", e);
        }
    }
}