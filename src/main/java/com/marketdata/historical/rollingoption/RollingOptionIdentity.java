package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.instrument.model.OptionType;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Deterministic identity for a Dhan ATM-relative rolling-option series (Batch 4 / Task 2.2).
 *
 * <p>A rolling series is identified by the full tuple of request parameters that select it
 * (provider, underlying, exchange segment, instrument type, expiry flag/code, ATM-relative
 * strike label, option type and candle interval) -- never by an exact strike price or contract
 * expiry, since those can differ between two adjacent observations of the "same" series (see
 * {@link com.marketdata.historical.dhan.rollingoption.RollingOptionObservation}'s javadoc).
 * This is deliberately a distinct identity space from canonical listed-instrument identity: two
 * different concepts must never collide or be substitutable for one another.
 *
 * <p>Uses the same name-based ({@code UUID.nameUUIDFromBytes}, MD5) construction as
 * {@code HistoricalArchiveRecord.computeLogicalEventId} so that the same logical series always
 * resolves to the same id across retries, restarts and job resumes (Task 2.2's "stable logical
 * identity" requirement) -- never a random UUID per publish/retry.
 */
public final class RollingOptionIdentity {

    private RollingOptionIdentity() {
    }

    public static UUID computeRollingSeriesId(
            String provider,
            String underlyingSecurityId,
            String exchangeSegment,
            String instrumentType,
            RollingOptionExpiryFlag expiryFlag,
            int expiryCode,
            String strike,
            OptionType optionType,
            int intervalMinutes
    ) {
        String key = String.join("|",
                provider, underlyingSecurityId, exchangeSegment, instrumentType,
                expiryFlag.name(), Integer.toString(expiryCode), strike, optionType.name(),
                Integer.toString(intervalMinutes));
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
    }
}
