package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

/**
 * Thin REST client for the Flink JobManager (no new HTTP-client dependency: this codebase's
 * existing convention for outbound HTTP, e.g. {@code DhanInstrumentMappingSyncService}, is
 * {@code java.net.http.HttpClient} directly rather than Spring's {@code RestTemplate}/{@code
 * WebClient}, neither of which is configured as a bean anywhere in this module).
 *
 * <p>Implements exactly the three REST calls {@code
 * docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md} section 2 calls for: upload-once /
 * run (submission), job-status polling, and cancellation -- against the existing {@code
 * flink-jobmanager} session cluster (see {@code docker-compose.yml}), never a new cluster.</p>
 */
@Component
public class FlinkRestClient {

    private static final Logger log = LoggerFactory.getLogger(FlinkRestClient.class);
    private static final String ENTRY_CLASS = "com.marketdata.datalake.job.DatasetDerivationJob";

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final String baseUrl;
    private final String jarPath;
    private final Duration requestTimeout;

    private volatile String cachedJarId;

    public FlinkRestClient(
            @Value("${marketdata.historical.derivation.flink.rest-base-url:http://localhost:8081}") String baseUrl,
            @Value("${marketdata.historical.derivation.flink.jar-path:flink-datalake/target/flink-datalake-job.jar}") String jarPath,
            @Value("${marketdata.historical.derivation.flink.request-timeout-seconds:30}") long requestTimeoutSeconds
    ) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.jarPath = jarPath;
        this.requestTimeout = Duration.ofSeconds(requestTimeoutSeconds);
    }

    /** Backward-compatible overload (no deterministic job name); delegates to {@link
     * #submitJob(String, String, String)} with {@code jobName = null}. */
    public String submitJob(String tasksJson, String resultsFilePath) throws IOException, InterruptedException {
        return submitJob(tasksJson, resultsFilePath, null);
    }

    /** Submits the derivation job with the given JSON task list; returns the Flink job id.
     * {@code resultsFilePath}, when non-null, is passed as a second program argument -- the
     * shared-filesystem path {@link com.marketdata.datalake.job.DerivationResultFileSink
     * (flink-datalake)} writes per-task commit evidence to for Part 1 residual remediation
     * item 4's job-specific completion verification. {@code jobName}, when non-null, is passed
     * as a third program argument and becomes the Flink job's display name (Part 1 residual
     * remediation item 6), so an uncertain submission can later be reconciled by name via
     * {@link #findJobIdByName}. */
    public String submitJob(String tasksJson, String resultsFilePath, String jobName) throws IOException, InterruptedException {
        String jarId = resolveJarId();
        ObjectNode body = objectMapper.createObjectNode();
        ArrayNode argsList = body.putArray("programArgsList");
        argsList.add(tasksJson);
        if (resultsFilePath != null || jobName != null) {
            argsList.add(resultsFilePath == null ? "" : resultsFilePath);
        }
        if (jobName != null) {
            argsList.add(jobName);
        }
        body.put("entryClass", ENTRY_CLASS);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jars/" + jarId + "/run"))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body), StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 404) {
            // The cached jarId is stale (e.g. JobManager restarted and lost its /tmp uploads);
            // invalidate and retry exactly once with a fresh upload.
            log.warn("Flink reported jarId {} not found (HTTP 404); re-uploading and retrying once.", jarId);
            cachedJarId = null;
            String freshJarId = resolveJarId();
            request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/jars/" + freshJarId + "/run"))
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body), StandardCharsets.UTF_8))
                    .build();
            response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        }
        if (response.statusCode() / 100 != 2) {
            throw new FlinkSubmissionException(
                    "Flink job submission failed: HTTP " + response.statusCode() + " body=" + response.body());
        }
        JsonNode json = objectMapper.readTree(response.body());
        JsonNode jobIdNode = json.get("jobid");
        if (jobIdNode == null || jobIdNode.isNull()) {
            throw new FlinkSubmissionException("Flink job submission response missing jobid: " + response.body());
        }
        return jobIdNode.asText();
    }

    /**
     * Batch 3 / R1.07: tri-state outcome of {@link #findJobIdByName(String)}. The previous
     * {@code Optional<String>} return conflated two semantically opposite cases under one empty
     * value: "the overview listing was read successfully and definitively contains no job with
     * this name" (safe to treat as genuinely never submitted) versus "the listing could not be
     * read at all" (the job's true status is unknown -- it may still exist in Flink). Conflating
     * these risks a duplicate resubmission or an incorrect failure for a job that is actually
     * still running. Callers must never resubmit or fail a job on {@link Uncertain}; only on
     * {@link ConfirmedNotFound}.
     */
    public sealed interface JobLookupResult {
        record Found(String jobId) implements JobLookupResult {
        }

        record ConfirmedNotFound() implements JobLookupResult {
        }

        record Uncertain(String reason) implements JobLookupResult {
        }
    }

    /**
     * Searches Flink's {@code /jobs/overview} listing (covers both currently-running and
     * recently-completed/archived jobs the JobManager still remembers) for a job whose {@code
     * name} exactly matches {@code jobName}, returning its Flink job id if found. Used by Part 1
     * residual remediation item 6's uncertain-submission reconciliation: when a submission's
     * HTTP outcome was lost (e.g. a crash or timeout after Flink already accepted the request),
     * the job can still be found by the deterministic name it was submitted under, without
     * risking a duplicate resubmission.
     */
    public JobLookupResult findJobIdByName(String jobName) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/jobs/overview"))
                    .timeout(requestTimeout)
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                String reason = "Flink /jobs/overview listing failed: HTTP " + response.statusCode()
                        + " body=" + response.body();
                log.warn(reason);
                return new JobLookupResult.Uncertain(reason);
            }
            JsonNode jobs = objectMapper.readTree(response.body()).path("jobs");
            for (JsonNode job : jobs) {
                if (jobName.equals(job.path("name").asText())) {
                    return new JobLookupResult.Found(job.path("jid").asText());
                }
            }
            return new JobLookupResult.ConfirmedNotFound();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String reason = "Failed to query Flink /jobs/overview while reconciling job name " + jobName
                    + ": " + e.getMessage();
            log.warn(reason);
            return new JobLookupResult.Uncertain(reason);
        }
    }

    /** Polls the current state of a previously submitted Flink job. */
    public FlinkJobState pollStatus(String flinkJobId) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jobs/" + flinkJobId))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 404) {
            return FlinkJobState.NOT_FOUND;
        }
        if (response.statusCode() / 100 != 2) {
            throw new FlinkSubmissionException(
                    "Flink job status poll failed: HTTP " + response.statusCode() + " body=" + response.body());
        }
        JsonNode json = objectMapper.readTree(response.body());
        String state = json.path("state").asText("UNKNOWN");
        return FlinkJobState.fromFlinkState(state);
    }

    /** Best-effort cancellation; failures are logged, not thrown -- cancellation is advisory
     * (used when a job is superseded or stuck), callers must not assume success. */
    public void cancel(String flinkJobId) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/jobs/" + flinkJobId + "?mode=cancel"))
                    .timeout(requestTimeout)
                    .method("PATCH", HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                log.warn("Flink job cancel request for {} returned HTTP {}: {}",
                        flinkJobId, response.statusCode(), response.body());
            }
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("Flink job cancel request for {} failed: {}", flinkJobId, e.getMessage());
        }
    }

    private synchronized String resolveJarId() throws IOException, InterruptedException {
        if (cachedJarId != null) {
            return cachedJarId;
        }
        String jarFileName = Path.of(jarPath).getFileName().toString();

        HttpRequest listRequest = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jars"))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> listResponse = httpClient.send(listRequest, HttpResponse.BodyHandlers.ofString());
        if (listResponse.statusCode() == 200) {
            JsonNode files = objectMapper.readTree(listResponse.body()).path("files");
            for (JsonNode file : files) {
                if (jarFileName.equals(file.path("name").asText())) {
                    cachedJarId = file.path("id").asText();
                    return cachedJarId;
                }
            }
        }
        cachedJarId = uploadJar(jarFileName);
        return cachedJarId;
    }

    private String uploadJar(String jarFileName) throws IOException, InterruptedException {
        byte[] jarBytes = Files.readAllBytes(Path.of(jarPath));
        String boundary = "flink-jar-upload-" + UUID.randomUUID();
        byte[] body = buildMultipartBody(boundary, jarFileName, jarBytes);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jars/upload"))
                .timeout(requestTimeout)
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new FlinkSubmissionException(
                    "Flink jar upload failed: HTTP " + response.statusCode() + " body=" + response.body());
        }
        JsonNode json = objectMapper.readTree(response.body());
        String filename = json.path("filename").asText();
        if (filename.isBlank()) {
            throw new FlinkSubmissionException("Flink jar upload response missing filename: " + response.body());
        }
        return Path.of(filename).getFileName().toString();
    }

    private static byte[] buildMultipartBody(String boundary, String jarFileName, byte[] jarBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String header = "--" + boundary + "\r\n"
                + "Content-Disposition: form-data; name=\"jarfile\"; filename=\"" + jarFileName + "\"\r\n"
                + "Content-Type: application/java-archive\r\n\r\n";
        out.write(header.getBytes(StandardCharsets.UTF_8));
        out.write(jarBytes);
        out.write(("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
        return out.toByteArray();
    }

    /** Thrown for Flink submission-mechanism failures (HTTP/network/malformed-response); never
     * thrown for a genuinely terminal job state (FAILED/CANCELED), which is a normal {@link
     * FlinkJobState} value the caller is expected to handle, not an exception. */
    public static final class FlinkSubmissionException extends RuntimeException {
        public FlinkSubmissionException(String message) {
            super(message);
        }
    }
}
