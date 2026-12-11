package com.marketdata.candle.correction.outbox;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Reads committed correction history from the same transaction that recorded its before image. */
@RestController
@RequestMapping("/api/v1/historical/candle-correction-evidence")
public class CandleCorrectionEvidenceController {
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final LiveMarketDataProvider live;

    public CandleCorrectionEvidenceController(JdbcTemplate jdbc, ObjectMapper json, LiveMarketDataProvider live) {
        this.jdbc = jdbc;
        this.json = json;
        this.live = live;
    }

    public record Request(UUID canonicalInstrumentId, ProviderName provider, long instrumentToken, TimeFrame timeFrame,
                          Instant bucketStart, Instant bucketEnd, int firstSequence, int lastSequence,
                          UUID anchorCorrectionId, Instant knownBy) {}
    public record Revision(JsonNode payload, Instant recordedAt, Instant publishedAt) {}
    public record Response(String status, Request request, List<Revision> revisions) {}

    @PostMapping
    public Response read(@RequestBody Request request) {
        if (request.canonicalInstrumentId() == null || request.provider() == null || request.instrumentToken() <= 0
                || request.timeFrame() == null || request.bucketStart() == null || request.bucketEnd() == null
                || !request.bucketStart().isBefore(request.bucketEnd()) || request.knownBy() == null
                || request.anchorCorrectionId() == null || request.firstSequence() < 0
                || request.lastSequence() < Math.max(1, request.firstSequence())
                || (long) request.lastSequence() - request.firstSequence() >= 32) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid bounded correction request");
        }
        if (request.provider() != live.current()) return unavailable(request);
        var rows = jdbc.query("""
                SELECT o.payload::text, o.created_at, o.published_at
                FROM candle_corrections c JOIN candle_correction_outbox o ON o.correction_id = c.id
                WHERE c.instrument_token = ? AND c.bucket_start = ? AND c.timeframe = ?
                  AND c.applied_at <= ? AND o.created_at <= ? AND o.instrument_token = c.instrument_token
                  AND o.bucket_start_time = c.bucket_start AND o.timeframe = c.timeframe
                  AND o.payload ->> 'correctionSequence' ~ '^[0-9]{1,10}$'
                  AND (o.payload ->> 'correctionSequence')::bigint BETWEEN ? AND ?
                ORDER BY (o.payload ->> 'correctionSequence')::bigint, o.correction_id LIMIT 33
                """, (rs, row) -> new Revision(tree(rs.getString(1)), rs.getTimestamp(2).toInstant(),
                        rs.getTimestamp(3) == null ? null : rs.getTimestamp(3).toInstant()),
                request.instrumentToken(), request.bucketStart().atOffset(ZoneOffset.UTC), request.timeFrame().getCode(),
                request.knownBy().atOffset(ZoneOffset.UTC), request.knownBy().atOffset(ZoneOffset.UTC),
                Math.max(1, request.firstSequence()), request.lastSequence());
        var revisions = new ArrayList<Revision>();
        long sequence = Math.max(1, request.firstSequence());
        for (var row : rows) {
            var payload = row.payload();
            if (sequence > request.lastSequence() || payload.path("correctionSequence").asLong(-1) != sequence
                    || !request.provider().name().equals(payload.path("recoveryProvider").asText())
                    || !request.canonicalInstrumentId().toString().equals(payload.path("recoveryCanonicalId").asText())
                    || !matches(payload.path("originalCandle"), request)
                    || !matches(payload.path("correctedCandle"), request)
                    || sequence == request.lastSequence()
                        && !request.anchorCorrectionId().toString().equals(payload.path("correctionId").asText())) {
                return unavailable(request);
            }
            revisions.add(row);
            sequence++;
        }
        if (sequence != (long) request.lastSequence() + 1) return unavailable(request);
        return new Response("COMPLETE", request, List.copyOf(revisions));
    }

    private boolean matches(JsonNode candle, Request q) {
        try {
            return candle.path("instrumentToken").asLong(-1) == q.instrumentToken()
                    && candle.path("timeFrame").asText().equals(q.timeFrame().name())
                    && Instant.parse(candle.path("bucketStartTime").asText()).equals(q.bucketStart())
                    && Instant.parse(candle.path("bucketEndTime").asText()).equals(q.bucketEnd());
        } catch (java.time.format.DateTimeParseException invalid) {
            return false;
        }
    }

    private JsonNode tree(String value) {
        try {
            return json.readTree(value);
        } catch (java.io.IOException malformed) {
            throw new IllegalStateException("Invalid retained correction payload", malformed);
        }
    }

    private Response unavailable(Request request) {
        return new Response("UNAVAILABLE", request, List.of());
    }
}
