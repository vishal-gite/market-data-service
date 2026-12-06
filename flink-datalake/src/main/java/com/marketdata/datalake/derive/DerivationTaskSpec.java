package com.marketdata.datalake.derive;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * One unit of derivation work: "derive these target timeframes for this instrument's
 * trading session on this date". Session boundaries ({@code sessionStart}/{@code
 * sessionEnd}) are resolved by the caller (the Spring-side orchestration service, which
 * owns {@code TradingCalendarServiceImpl}/{@code MarketSessionResolver} and therefore
 * knows about holidays and special/shortened sessions) -- flink-datalake is
 * deliberately calendar-agnostic (see {@link SessionAwareTimeframeDerivationEngine}
 * class javadoc: this module has no compile-time dependency on the main project's
 * calendar package), so special-session support is achieved by the orchestration
 * layer passing the already-resolved real boundaries for that specific date, not by
 * duplicating holiday/special-session logic here.
 *
 * <p>A plain mutable POJO (not a Java record) so Flink's POJO serializer applies when
 * this type flows through a {@code DataStream}, consistent with {@code
 * ArchiveCandleRecord}'s documented rationale.</p>
 */
public final class DerivationTaskSpec implements Serializable {

    private static final long serialVersionUID = 1L;

    private String canonicalInstrumentId;
    private String provider;
    private String tradingDate;
    private Instant sessionStart;
    private Instant sessionEnd;
    private List<String> targetTimeFrameCodes = new ArrayList<>();

    public DerivationTaskSpec() {
        // Required no-arg constructor for Flink's POJO serializer.
    }

    public DerivationTaskSpec(String canonicalInstrumentId, String provider, String tradingDate,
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

    /** Durable, deterministic operation id for rem-4.4 idempotent re-publication of this task. */
    public String operationId() {
        return "derive:" + canonicalInstrumentId + ":" + tradingDate + ":"
                + String.join(",", targetTimeFrameCodes);
    }

    @Override
    public String toString() {
        return "DerivationTaskSpec{" + canonicalInstrumentId + ", " + tradingDate + ", "
                + targetTimeFrameCodes + '}';
    }
}
