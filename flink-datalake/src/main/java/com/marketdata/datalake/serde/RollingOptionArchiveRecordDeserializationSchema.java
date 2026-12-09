package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveRollingOptionRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.model.RollingOptionRecordValidator;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Deserializes each raw Kafka record from {@code marketdata.historical.rolling-option-archive}
 * into zero or more {@link RollingOptionParsedEnvelope}s (Batch 8, closes KI-50): one Kafka
 * message carries a whole chunk's {@code List<RollingOptionObservation>}, so this flattens it
 * into one envelope per observation, each independently validated and independently routable to
 * the Iceberg sink or the dead-letter topic -- a single bad observation in an otherwise-valid
 * chunk never discards its valid siblings.
 *
 * <p>Never throws: a malformed payload becomes one DLQ envelope for the whole raw record (it
 * cannot be flattened, since it was never successfully parsed); a chunk-level or per-observation
 * validation failure becomes a DLQ envelope naming the specific rejection reason, mirroring
 * {@link ArchiveRecordDeserializationSchema}'s "no silent event loss" principle.</p>
 */
public final class RollingOptionArchiveRecordDeserializationSchema
        implements KafkaRecordDeserializationSchema<RollingOptionParsedEnvelope> {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(RollingOptionArchiveRecordDeserializationSchema.class);

    private static final int SUPPORTED_SCHEMA_VERSION_MAX = 1;

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<RollingOptionParsedEnvelope> out) {
        byte[] valueBytes = consumerRecord.value();
        String raw = valueBytes == null ? "" : new String(valueBytes, StandardCharsets.UTF_8);
        RollingOptionArchiveEventJson event;
        try {
            event = ArchiveJsonMapper.get().readValue(raw, RollingOptionArchiveEventJson.class);
        } catch (Exception e) {
            log.warn("Failed to parse rolling-option archive event from topic={} partition={} offset={}: {}",
                    consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), e.toString());
            out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw, "parse error: " + e)));
            return;
        }

        if (event == null) {
            // A JSON payload of the literal "null" (or an empty body) parses successfully
            // (no exception) but yields a null envelope -- distinct from a parse error, and
            // must be routed to DLQ rather than dereferenced (closes KI-63).
            out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw,
                    "null rolling-option archive event envelope")));
            return;
        }

        if (event.schemaVersion <= 0 || event.schemaVersion > SUPPORTED_SCHEMA_VERSION_MAX) {
            out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw,
                    "unsupported event schemaVersion " + event.schemaVersion)));
            return;
        }
        if (event.rollingSeriesId == null || event.sourceJobId == null || event.sourceChunkId == null) {
            out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw,
                    "missing rollingSeriesId/sourceJobId/sourceChunkId at event level")));
            return;
        }

        List<RollingOptionArchiveEventJson.RollingOptionObservationJson> observations = event.observations;
        if (observations == null || observations.isEmpty()) {
            // An empty chunk is not itself an error (the upstream job may legitimately
            // publish a zero-observation chunk), but it is unusual enough to warrant a log
            // line rather than silent disappearance.
            log.info("Rolling-option archive event {} (series {}, chunk {}) carried zero observations",
                    event.logicalEventId, event.rollingSeriesId, event.sourceChunkId);
            return;
        }

        Instant ingestedAt = Instant.now();
        for (RollingOptionArchiveEventJson.RollingOptionObservationJson observation : observations) {
            if (observation == null) {
                // A JSON array element of literal "null" (e.g. "observations": [null, {...}])
                // parses successfully into a null list entry; route it to DLQ instead of
                // dereferencing it in toRecord()/computeRecordId() (closes KI-63). Other, valid
                // observations in the same chunk are unaffected.
                out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw,
                        "null observation entry (series=" + event.rollingSeriesId
                                + ", chunk=" + event.sourceChunkId + ")")));
                continue;
            }
            ArchiveRollingOptionRecord record = toRecord(event, observation, ingestedAt);
            Optional<String> rejectionReason = RollingOptionRecordValidator.validate(record);
            if (rejectionReason.isPresent()) {
                out.collect(RollingOptionParsedEnvelope.ofDlq(toDlqEvent(consumerRecord,
                        raw, "observation rejected: " + rejectionReason.get()
                                + " (series=" + event.rollingSeriesId + ", chunk=" + event.sourceChunkId + ")")));
                continue;
            }
            out.collect(RollingOptionParsedEnvelope.ofRecord(record));
        }
    }

    private static ArchiveRollingOptionRecord toRecord(
            RollingOptionArchiveEventJson event,
            RollingOptionArchiveEventJson.RollingOptionObservationJson observation,
            Instant ingestedAt) {
        ArchiveRollingOptionRecord record = new ArchiveRollingOptionRecord();
        record.setSchemaVersion(event.schemaVersion);
        record.setRecordId(computeRecordId(event, observation));
        record.setRollingSeriesId(event.rollingSeriesId.toString());
        record.setDatasetCategory(event.datasetCategory);
        record.setSourceProvider(observation.sourceProvider);
        record.setUnderlyingSecurityId(observation.underlyingSecurityId);
        record.setExchangeSegment(observation.exchangeSegment);
        record.setInstrumentType(observation.instrumentType);
        record.setExpiryFlag(observation.expiryFlag);
        record.setExpiryCode(observation.expiryCode);
        record.setStrikeLabel(observation.strike);
        record.setOptionType(observation.optionType);
        record.setObservationTime(observation.observationTime);
        record.setOpen(observation.open);
        record.setHigh(observation.high);
        record.setLow(observation.low);
        record.setClose(observation.close);
        record.setVolume(observation.volume);
        record.setOpenInterest(observation.openInterest);
        record.setActualStrike(observation.actualStrike);
        record.setUnderlyingSpot(observation.underlyingSpot);
        record.setImpliedVolatility(observation.impliedVolatility);
        record.setSourceJobId(event.sourceJobId.toString());
        record.setSourceChunkId(event.sourceChunkId.toString());
        record.setIngestedAt(ingestedAt);
        record.setIntervalMinutes(event.intervalMinutes);
        return record;
    }

    /**
     * Deterministic identity over the full content tuple that distinguishes one observation
     * from another within a chunk, so a redelivered/replayed Kafka message (at-least-once
     * delivery, see {@code RollingOptionOutboxDispatcher}'s javadoc) produces the same
     * {@code recordId} rather than a duplicate row -- never a random UUID.
     */
    private static String computeRecordId(
            RollingOptionArchiveEventJson event,
            RollingOptionArchiveEventJson.RollingOptionObservationJson observation) {
        String content = event.sourceChunkId + "|" + event.schemaVersion + "|"
                + observation.strike + "|" + observation.optionType + "|"
                + observation.expiryFlag + "|" + observation.expiryCode + "|"
                + observation.observationTime;
        return UUID.nameUUIDFromBytes(content.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static DlqEvent toDlqEvent(ConsumerRecord<byte[], byte[]> consumerRecord, String raw, String reason) {
        return new DlqEvent(raw, reason, Instant.now(), consumerRecord.topic(),
                consumerRecord.partition(), consumerRecord.offset());
    }

    @Override
    public TypeInformation<RollingOptionParsedEnvelope> getProducedType() {
        return TypeInformation.of(RollingOptionParsedEnvelope.class);
    }
}
