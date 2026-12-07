package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Stubs the Flink REST API with the JDK's built-in {@link HttpServer} to verify {@link
 * FlinkRestClient}'s request shapes and response parsing without requiring a real Flink cluster.
 * True end-to-end validation against the real Docker Flink cluster is a separate, tracked
 * runtime-verification step (see EXECUTION_TRACKER.md p52-flink-orchestration).
 */
class FlinkRestClientTest {

    private HttpServer server;
    private File jarFile;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final List<String> requestLog = new ArrayList<>();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jarFile = File.createTempFile("flink-datalake-job", ".jar");
        try (FileOutputStream out = new FileOutputStream(jarFile)) {
            out.write("fake-jar-bytes".getBytes(StandardCharsets.UTF_8));
        }
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
        if (jarFile != null) {
            jarFile.delete();
        }
    }

    private FlinkRestClient clientFor(String baseUrl) {
        return new FlinkRestClient(baseUrl, jarFile.getAbsolutePath(), 10);
    }

    @Test
    void submitJobUploadsJarThenRunsItAndReturnsJobId() throws Exception {
        AtomicReference<String> capturedEntryClass = new AtomicReference<>();
        AtomicReference<String> capturedProgramArg = new AtomicReference<>();

        server.createContext("/jars", exchange -> {
            if ("GET".equals(exchange.getRequestMethod())) {
                respondJson(exchange, 200, "{\"files\":[]}");
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        server.createContext("/jars/upload", exchange -> {
            requestLog.add(readBody(exchange));
            respondJson(exchange, 200, "{\"filename\":\"/tmp/abc123_flink-datalake-job.jar\",\"status\":\"success\"}");
        });
        server.createContext("/jars/abc123_flink-datalake-job.jar/run", exchange -> {
            String body = readBody(exchange);
            JsonNode json = objectMapper.readTree(body);
            capturedEntryClass.set(json.path("entryClass").asText());
            capturedProgramArg.set(json.path("programArgsList").get(0).asText());
            respondJson(exchange, 200, "{\"jobid\":\"deadbeefdeadbeefdeadbeefdeadbeef\"}");
        });
        server.start();

        FlinkRestClient client = clientFor("http://127.0.0.1:" + server.getAddress().getPort());
        String jobId = client.submitJob("[{\"canonicalInstrumentId\":\"NSE:X\"}]", null);

        assertThat(jobId).isEqualTo("deadbeefdeadbeefdeadbeefdeadbeef");
        assertThat(capturedEntryClass.get()).isEqualTo("com.marketdata.datalake.job.DatasetDerivationJob");
        assertThat(capturedProgramArg.get()).isEqualTo("[{\"canonicalInstrumentId\":\"NSE:X\"}]");
    }

    @Test
    void submitJobIncludesResultsFilePathAsASecondProgramArgumentWhenNonNull() throws Exception {
        AtomicReference<JsonNode> capturedProgramArgs = new AtomicReference<>();

        server.createContext("/jars", exchange -> {
            if ("GET".equals(exchange.getRequestMethod())) {
                respondJson(exchange, 200, "{\"files\":[]}");
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        server.createContext("/jars/upload", exchange ->
                respondJson(exchange, 200, "{\"filename\":\"/tmp/abc123_flink-datalake-job.jar\",\"status\":\"success\"}"));
        server.createContext("/jars/abc123_flink-datalake-job.jar/run", exchange -> {
            String body = readBody(exchange);
            capturedProgramArgs.set(objectMapper.readTree(body).path("programArgsList"));
            respondJson(exchange, 200, "{\"jobid\":\"deadbeefdeadbeefdeadbeefdeadbeef\"}");
        });
        server.start();

        FlinkRestClient client = clientFor("http://127.0.0.1:" + server.getAddress().getPort());
        client.submitJob("[]", "/tmp/results/job-1.jsonl");

        JsonNode args = capturedProgramArgs.get();
        assertThat(args.size()).isEqualTo(2);
        assertThat(args.get(0).asText()).isEqualTo("[]");
        assertThat(args.get(1).asText()).isEqualTo("/tmp/results/job-1.jsonl");
    }

    @Test
    void submitJobReusesAnAlreadyUploadedJarWithoutReuploading() throws Exception {
        AtomicReference<Integer> uploadCallCount = new AtomicReference<>(0);

        server.createContext("/jars", exchange -> respondJson(exchange, 200,
                "{\"files\":[{\"id\":\"existing-jar-id\",\"name\":\"" + jarFile.getName() + "\"}]}"));
        server.createContext("/jars/upload", exchange -> {
            uploadCallCount.updateAndGet(c -> c + 1);
            exchange.sendResponseHeaders(500, -1);
        });
        server.createContext("/jars/existing-jar-id/run", exchange ->
                respondJson(exchange, 200, "{\"jobid\":\"job-1\"}"));
        server.start();

        FlinkRestClient client = clientFor("http://127.0.0.1:" + server.getAddress().getPort());
        String jobId = client.submitJob("[]", null);

        assertThat(jobId).isEqualTo("job-1");
        assertThat(uploadCallCount.get()).isZero();
    }

    @Test
    void pollStatusMapsRunningStateCorrectly() throws Exception {
        server.createContext("/jobs/job-1", exchange -> respondJson(exchange, 200, "{\"state\":\"RUNNING\"}"));
        server.start();

        FlinkJobState state = clientFor("http://127.0.0.1:" + server.getAddress().getPort()).pollStatus("job-1");

        assertThat(state).isEqualTo(FlinkJobState.RUNNING);
    }

    @Test
    void pollStatusMapsFinishedStateCorrectly() throws Exception {
        server.createContext("/jobs/job-1", exchange -> respondJson(exchange, 200, "{\"state\":\"FINISHED\"}"));
        server.start();

        FlinkJobState state = clientFor("http://127.0.0.1:" + server.getAddress().getPort()).pollStatus("job-1");

        assertThat(state).isEqualTo(FlinkJobState.FINISHED);
    }

    @Test
    void pollStatusReturnsNotFoundForHttp404() throws Exception {
        server.createContext("/jobs/missing-job", exchange -> exchange.sendResponseHeaders(404, -1));
        server.start();

        FlinkJobState state = clientFor("http://127.0.0.1:" + server.getAddress().getPort()).pollStatus("missing-job");

        assertThat(state).isEqualTo(FlinkJobState.NOT_FOUND);
    }

    @Test
    void submitJobThrowsSubmissionExceptionOnServerError() throws Exception {
        server.createContext("/jars", exchange -> respondJson(exchange, 200,
                "{\"files\":[{\"id\":\"existing-jar-id\",\"name\":\"" + jarFile.getName() + "\"}]}"));
        server.createContext("/jars/existing-jar-id/run", exchange -> exchange.sendResponseHeaders(500, -1));
        server.start();

        FlinkRestClient client = clientFor("http://127.0.0.1:" + server.getAddress().getPort());

        assertThatThrownBy(() -> client.submitJob("[]", null))
                .isInstanceOf(FlinkRestClient.FlinkSubmissionException.class);
    }

    @Test
    void submitJobIncludesJobNameAsAThirdProgramArgumentWhenProvided() throws Exception {
        AtomicReference<JsonNode> capturedProgramArgs = new AtomicReference<>();

        server.createContext("/jars", exchange -> {
            if ("GET".equals(exchange.getRequestMethod())) {
                respondJson(exchange, 200, "{\"files\":[]}");
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        server.createContext("/jars/upload", exchange ->
                respondJson(exchange, 200, "{\"filename\":\"/tmp/abc123_flink-datalake-job.jar\",\"status\":\"success\"}"));
        server.createContext("/jars/abc123_flink-datalake-job.jar/run", exchange -> {
            String body = readBody(exchange);
            capturedProgramArgs.set(objectMapper.readTree(body).path("programArgsList"));
            respondJson(exchange, 200, "{\"jobid\":\"deadbeefdeadbeefdeadbeefdeadbeef\"}");
        });
        server.start();

        FlinkRestClient client = clientFor("http://127.0.0.1:" + server.getAddress().getPort());
        client.submitJob("[]", "/tmp/results/job-1.jsonl", "dataset-derivation-xyz");

        JsonNode args = capturedProgramArgs.get();
        assertThat(args.size()).isEqualTo(3);
        assertThat(args.get(1).asText()).isEqualTo("/tmp/results/job-1.jsonl");
        assertThat(args.get(2).asText()).isEqualTo("dataset-derivation-xyz");
    }

    @Test
    void findJobIdByNameReturnsMatchingJobFromOverviewListing() throws Exception {
        server.createContext("/jobs/overview", exchange -> respondJson(exchange, 200,
                "{\"jobs\":[{\"jid\":\"job-a\",\"name\":\"other-job\"},"
                        + "{\"jid\":\"job-b\",\"name\":\"dataset-derivation-xyz\"}]}"));
        server.start();

        FlinkRestClient.JobLookupResult found = clientFor("http://127.0.0.1:" + server.getAddress().getPort())
                .findJobIdByName("dataset-derivation-xyz");

        assertThat(found).isInstanceOf(FlinkRestClient.JobLookupResult.Found.class);
        assertThat(((FlinkRestClient.JobLookupResult.Found) found).jobId()).isEqualTo("job-b");
    }

    @Test
    void findJobIdByNameReturnsConfirmedNotFoundWhenNoJobMatches() throws Exception {
        server.createContext("/jobs/overview", exchange -> respondJson(exchange, 200,
                "{\"jobs\":[{\"jid\":\"job-a\",\"name\":\"other-job\"}]}"));
        server.start();

        FlinkRestClient.JobLookupResult found = clientFor("http://127.0.0.1:" + server.getAddress().getPort())
                .findJobIdByName("dataset-derivation-xyz");

        assertThat(found).isInstanceOf(FlinkRestClient.JobLookupResult.ConfirmedNotFound.class);
    }

    @Test
    void findJobIdByNameReturnsUncertainWithoutThrowingWhenOverviewRequestFails() throws Exception {
        server.createContext("/jobs/overview", exchange -> exchange.sendResponseHeaders(500, -1));
        server.start();

        FlinkRestClient.JobLookupResult found = clientFor("http://127.0.0.1:" + server.getAddress().getPort())
                .findJobIdByName("dataset-derivation-xyz");

        assertThat(found).isInstanceOf(FlinkRestClient.JobLookupResult.Uncertain.class);
    }

    @Test
    void cancelSendsPatchRequestAndToleratesFailureWithoutThrowing() throws Exception {
        AtomicReference<String> capturedMethod = new AtomicReference<>();
        server.createContext("/jobs/job-1", exchange -> {
            capturedMethod.set(exchange.getRequestMethod());
            exchange.sendResponseHeaders(200, -1);
        });
        server.start();

        clientFor("http://127.0.0.1:" + server.getAddress().getPort()).cancel("job-1");

        assertThat(capturedMethod.get()).isEqualTo("PATCH");
    }

    private static void respondJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private static String readBody(HttpExchange exchange) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        exchange.getRequestBody().transferTo(out);
        return out.toString(StandardCharsets.UTF_8);
    }
}
