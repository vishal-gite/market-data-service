package com.marketdata.historical.derivation;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Spring-side mirror of {@code com.marketdata.datalake.derive.DerivationTaskSpec}
 * (flink-datalake module). Field names/JSON shape must stay byte-for-byte compatible
 * with that class's Jackson (de)serialization contract (see {@code
 * DatasetDerivationJob#deserializeTasks}) since this is how the two independently
 * built modules communicate -- there is deliberately no shared classpath between them
 * (see {@code flink-datalake/pom.xml} module javadoc), so this is a duplicated DTO,
 * not a shared type, consistent with the same pattern already used for {@code
 * TimeFrame}/{@code ArchiveCandleRecord}.
 */
public final class DerivationTaskSpecDto implements Serializable {

    private static final long serialVersionUID = 1L;

    private String canonicalInstrumentId;
    private String provider;
    private String tradingDate;
    private Instant sessionStart;
    private Instant sessionEnd;
    private List<String> targetTimeFrameCodes = new ArrayList<>();

    public DerivationTaskSpecDto() {
        // Jackson no-arg constructor.
    }

    public DerivationTaskSpecDto(String canonicalInstrumentId, String provider, String tradingDate,
            Instant sessionStart, Instant sessionEnd, List<String> targetTimeFrameCodes) {
        this.canonicalInstrumentId = Objects.requireNonNull(canonicalInstrumentId);
        this.provider = provider;
        this.tradingDate = Objects.requireNonNull(tradingDate);
        this.sessionStart = Objects.requireNonNull(sessionStart);
        this.sessionEnd = Objects.requireNonNull(sessionEnd);
        this.targetTimeFrameCodes = new ArrayList<>(Objects.requireNonNull(targetTimeFrameCodes));
    }

    public String getCanonicalInstrumentId() {
        return canonicalInstrumentId;
    }

    public void setCanonicalInstrumentId(String canonicalInstrumentId) {
        this.canonicalInstrumentId = canonicalInstrumentId;
    }

    public String getProvider() {
        return provider;
    }

    public void setProvider(String provider) {
        this.provider = provider;
    }

    public String getTradingDate() {
        return tradingDate;
    }

    public void setTradingDate(String tradingDate) {
        this.tradingDate = tradingDate;
    }

    public Instant getSessionStart() {
        return sessionStart;
    }

    public void setSessionStart(Instant sessionStart) {
        this.sessionStart = sessionStart;
    }

    public Instant getSessionEnd() {
        return sessionEnd;
    }

    public void setSessionEnd(Instant sessionEnd) {
        this.sessionEnd = sessionEnd;
    }

    public List<String> getTargetTimeFrameCodes() {
        return targetTimeFrameCodes;
    }

    public void setTargetTimeFrameCodes(List<String> targetTimeFrameCodes) {
        this.targetTimeFrameCodes = targetTimeFrameCodes;
    }

    /** Must match {@code DerivationTaskSpec#operationId()}'s exact format (not invoked here,
     * just used by the caller to build the batch-level idempotency key deterministically). */
    public String operationId() {
        return "derive:" + canonicalInstrumentId + ":" + tradingDate + ":" + String.join(",", targetTimeFrameCodes);
    }
}
