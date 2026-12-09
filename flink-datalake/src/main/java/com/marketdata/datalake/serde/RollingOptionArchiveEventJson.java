package com.marketdata.datalake.serde;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Jackson-only mirror of the main module's {@code RollingOptionArchiveEvent} record, used
 * purely to parse the raw Kafka JSON payload (Batch 8, closes KI-50). Not a Flink POJO -- this
 * class never crosses an operator boundary, it is only ever consumed synchronously inside
 * {@link RollingOptionArchiveRecordDeserializationSchema#deserialize}.
 */
final class RollingOptionArchiveEventJson {

    public UUID logicalEventId;
    public UUID rollingSeriesId;
    public String datasetCategory;
    public UUID sourceJobId;
    public UUID sourceChunkId;
    public int schemaVersion;
    public int intervalMinutes;
    public List<RollingOptionObservationJson> observations;
    public Instant publishedIntentAt;

    static final class RollingOptionObservationJson {
        public String underlyingSecurityId;
        public String exchangeSegment;
        public String instrumentType;
        public String expiryFlag;
        public int expiryCode;
        public String strike;
        public String optionType;
        public Instant observationTime;
        public BigDecimal open;
        public BigDecimal high;
        public BigDecimal low;
        public BigDecimal close;
        public Long volume;
        public Long openInterest;
        public BigDecimal actualStrike;
        public BigDecimal underlyingSpot;
        public BigDecimal impliedVolatility;
        public String sourceProvider;
    }
}
