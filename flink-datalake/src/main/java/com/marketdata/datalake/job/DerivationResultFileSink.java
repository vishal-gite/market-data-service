package com.marketdata.datalake.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.datalake.derive.DerivationTaskResult;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Part 1 residual remediation (item 4): writes one JSON line per {@link DerivationTaskResult}
 * to a shared-filesystem path, so the Spring-side {@code DerivationJobStatusPoller} has
 * job-specific, per-task output evidence to confirm a {@code FINISHED} Flink report actually
 * reflects this job's own complete, committed work -- replacing the previous global
 * pre/post-submission Iceberg snapshot-id diff, which could not distinguish this job's commits
 * from any unrelated concurrent Iceberg commit (another derivation job, a correction
 * reconciliation, or compaction), and which would never discover genuine per-task failures
 * because {@link com.marketdata.datalake.derive.DerivationTaskProcessor} intentionally isolates
 * task failures rather than throwing (so one bad instrument/date pair never aborts the whole
 * Flink job graph).
 *
 * <p>Always runs at parallelism 1 (see {@code DatasetDerivationJob#main}) so result lines never
 * interleave across concurrent writers to the same file; the file is truncated at job start
 * ({@link #open}) so a restarted/retried submission does not append to a stale, partial file
 * from a previous attempt.</p>
 */
final class DerivationResultFileSink extends RichSinkFunction<DerivationTaskResult> {

    private static final long serialVersionUID = 1L;
    private static final Logger log = LoggerFactory.getLogger(DerivationResultFileSink.class);

    private final String resultsFilePath;
    private transient ObjectMapper objectMapper;
    private transient BufferedWriter writer;

    DerivationResultFileSink(String resultsFilePath) {
        this.resultsFilePath = resultsFilePath;
    }

    @Override
    public void open(Configuration parameters) throws IOException {
        objectMapper = new ObjectMapper();
        Path path = Path.of(resultsFilePath);
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        log.info("DerivationResultFileSink: writing per-task results to {}", resultsFilePath);
    }

    @Override
    public void invoke(DerivationTaskResult value, Context context) throws IOException {
        writer.write(objectMapper.writeValueAsString(value));
        writer.newLine();
        writer.flush();
    }

    @Override
    public void close() throws IOException {
        if (writer != null) {
            writer.close();
        }
    }
}
