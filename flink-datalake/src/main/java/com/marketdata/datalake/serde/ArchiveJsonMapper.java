package com.marketdata.datalake.serde;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Single shared Jackson configuration used both to parse incoming
 * {@code ArchiveCandleRecord} JSON and to serialize {@code DlqEvent} JSON. Kept in
 * one place so the Flink job's JSON handling cannot silently drift from the
 * producer side's Jackson configuration.
 */
public final class ArchiveJsonMapper {

    private static final ObjectMapper INSTANCE = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private ArchiveJsonMapper() {
    }

    public static ObjectMapper get() {
        return INSTANCE;
    }
}
