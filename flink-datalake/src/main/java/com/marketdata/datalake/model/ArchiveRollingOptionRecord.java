package com.marketdata.datalake.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Flink/Iceberg-side mirror of a single observation from the main module's
 * {@code com.marketdata.historical.rollingoption.RollingOptionArchiveEvent} /
 * {@code com.marketdata.historical.dhan.rollingoption.RollingOptionObservation} (Batch 8, closes
 * KI-50). Deliberately duplicated rather than shared via a common jar, matching the existing
 * {@link ArchiveCandleRecord} convention for this independently-built module.
 *
 * <p>A plain mutable POJO (public no-arg constructor + getters/setters), not a Java record, for
 * the same Flink-POJO-serializer reason as {@link ArchiveCandleRecord}.
 *
 * <p>Every price/quantity/market field here is nullable by design: {@code null} always means
 * "not requested from the provider", never "observed zero" (see {@link
 * com.marketdata.datalake.iceberg.RollingOptionIcebergSchema}'s javadoc).
 *
 * <p>{@code intervalMinutes} (Part 5 / C2 fix) is the series' candle interval in minutes,
 * propagated end-to-end from the operational {@code rolling_option_ingestion_jobs} row so that
 * archived historical data alone (without any operational-database join) reveals the
 * observation frequency of a given rolling series.
 */
public class ArchiveRollingOptionRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private int schemaVersion;
    private String recordId;
    private String rollingSeriesId;
    private String datasetCategory;
    private String sourceProvider;
    private String underlyingSecurityId;
    private String exchangeSegment;
    private String instrumentType;
    private String expiryFlag;
    private int expiryCode;
    private String strikeLabel;
    private String optionType;
    private Instant observationTime;
    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;
    private Long volume;
    private Long openInterest;
    private BigDecimal actualStrike;
    private BigDecimal underlyingSpot;
    private BigDecimal impliedVolatility;
    private String sourceJobId;
    private String sourceChunkId;
    private Instant ingestedAt;
    private int intervalMinutes;

    public ArchiveRollingOptionRecord() {
        // Required no-arg constructor for Flink's POJO serializer and Jackson.
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(int schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getRecordId() {
        return recordId;
    }

    public void setRecordId(String recordId) {
        this.recordId = recordId;
    }

    public String getRollingSeriesId() {
        return rollingSeriesId;
    }

    public void setRollingSeriesId(String rollingSeriesId) {
        this.rollingSeriesId = rollingSeriesId;
    }

    public String getDatasetCategory() {
        return datasetCategory;
    }

    public void setDatasetCategory(String datasetCategory) {
        this.datasetCategory = datasetCategory;
    }

    public String getSourceProvider() {
        return sourceProvider;
    }

    public void setSourceProvider(String sourceProvider) {
        this.sourceProvider = sourceProvider;
    }

    public String getUnderlyingSecurityId() {
        return underlyingSecurityId;
    }

    public void setUnderlyingSecurityId(String underlyingSecurityId) {
        this.underlyingSecurityId = underlyingSecurityId;
    }

    public String getExchangeSegment() {
        return exchangeSegment;
    }

    public void setExchangeSegment(String exchangeSegment) {
        this.exchangeSegment = exchangeSegment;
    }

    public String getInstrumentType() {
        return instrumentType;
    }

    public void setInstrumentType(String instrumentType) {
        this.instrumentType = instrumentType;
    }

    public String getExpiryFlag() {
        return expiryFlag;
    }

    public void setExpiryFlag(String expiryFlag) {
        this.expiryFlag = expiryFlag;
    }

    public int getExpiryCode() {
        return expiryCode;
    }

    public void setExpiryCode(int expiryCode) {
        this.expiryCode = expiryCode;
    }

    /** The provider's ATM-relative strike label (e.g. {@code "ATM"}, {@code "ATM+1"}) -- never an absolute price. */
    public String getStrikeLabel() {
        return strikeLabel;
    }

    public void setStrikeLabel(String strikeLabel) {
        this.strikeLabel = strikeLabel;
    }

    public String getOptionType() {
        return optionType;
    }

    public void setOptionType(String optionType) {
        this.optionType = optionType;
    }

    public Instant getObservationTime() {
        return observationTime;
    }

    public void setObservationTime(Instant observationTime) {
        this.observationTime = observationTime;
    }

    public BigDecimal getOpen() {
        return open;
    }

    public void setOpen(BigDecimal open) {
        this.open = open;
    }

    public BigDecimal getHigh() {
        return high;
    }

    public void setHigh(BigDecimal high) {
        this.high = high;
    }

    public BigDecimal getLow() {
        return low;
    }

    public void setLow(BigDecimal low) {
        this.low = low;
    }

    public BigDecimal getClose() {
        return close;
    }

    public void setClose(BigDecimal close) {
        this.close = close;
    }

    public Long getVolume() {
        return volume;
    }

    public void setVolume(Long volume) {
        this.volume = volume;
    }

    public Long getOpenInterest() {
        return openInterest;
    }

    public void setOpenInterest(Long openInterest) {
        this.openInterest = openInterest;
    }

    /** Provider-resolved absolute strike price, when the provider actually supplied one -- never inferred. */
    public BigDecimal getActualStrike() {
        return actualStrike;
    }

    public void setActualStrike(BigDecimal actualStrike) {
        this.actualStrike = actualStrike;
    }

    public BigDecimal getUnderlyingSpot() {
        return underlyingSpot;
    }

    public void setUnderlyingSpot(BigDecimal underlyingSpot) {
        this.underlyingSpot = underlyingSpot;
    }

    /** Provider-supplied IV observation -- never calculated here (ADR-008: no pricing/IV in S1). */
    public BigDecimal getImpliedVolatility() {
        return impliedVolatility;
    }

    public void setImpliedVolatility(BigDecimal impliedVolatility) {
        this.impliedVolatility = impliedVolatility;
    }

    public String getSourceJobId() {
        return sourceJobId;
    }

    public void setSourceJobId(String sourceJobId) {
        this.sourceJobId = sourceJobId;
    }

    public String getSourceChunkId() {
        return sourceChunkId;
    }

    public void setSourceChunkId(String sourceChunkId) {
        this.sourceChunkId = sourceChunkId;
    }

    public Instant getIngestedAt() {
        return ingestedAt;
    }

    public void setIngestedAt(Instant ingestedAt) {
        this.ingestedAt = ingestedAt;
    }

    /** The series' candle interval in minutes (Part 5 / C2 fix) -- see the class javadoc. */
    public int getIntervalMinutes() {
        return intervalMinutes;
    }

    public void setIntervalMinutes(int intervalMinutes) {
        this.intervalMinutes = intervalMinutes;
    }

    @Override
    public String toString() {
        return "ArchiveRollingOptionRecord{rollingSeriesId=" + rollingSeriesId
                + ", strikeLabel=" + strikeLabel
                + ", observationTime=" + observationTime
                + ", sourceJobId=" + sourceJobId
                + ", sourceChunkId=" + sourceChunkId
                + '}';
    }
}
