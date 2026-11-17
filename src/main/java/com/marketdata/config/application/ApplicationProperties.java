package com.marketdata.config.application;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.Valid;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "marketdata")
public record ApplicationProperties(
        @Valid @NotNull Provider provider,
        @NotNull Ingestion ingestion,
        @NotNull Buffer buffer,
        @NotNull Health health,
        @NotNull Historical historical
) {
    @AssertTrue(message = "Dhan historical provider selection requires an enabled, fully configured Dhan adapter")
    public boolean isDhanHistoricalConfigurationValid() {
        boolean selected = provider != null && "dhan".equalsIgnoreCase(provider.historicalSelection());
        Dhan dhan = provider == null ? null : provider.dhan();
        if (!selected && (dhan == null || !dhan.enabled())) {
            return true;
        }
        if (!selected || dhan == null || !dhan.enabled()
                || dhan.accessToken() == null || dhan.accessToken().isBlank()
                || dhan.accessToken().chars().anyMatch(Character::isWhitespace)
                || dhan.timestampUnit() == null || dhan.timestampUnit().isBlank()
                || dhan.timestampEpoch() == null || dhan.timestampEpoch().isBlank()
                || dhan.intradayEndBoundary() == null || dhan.intradayEndBoundary().isBlank()
                || dhan.requestTimezone() == null || dhan.requestTimezone().isBlank()
                || dhan.maxRequestsPerSecond() < 1 || dhan.maxRequestsPerSecond() > 5) {
            return false;
        }
        try {
            TimestampUnit.valueOf(dhan.timestampUnit().trim().toUpperCase(java.util.Locale.ROOT));
            TimestampEpoch.valueOf(dhan.timestampEpoch().trim().toUpperCase(java.util.Locale.ROOT));
            IntradayEndBoundary.valueOf(dhan.intradayEndBoundary().trim().toUpperCase(java.util.Locale.ROOT));
            java.time.ZoneId.of(dhan.requestTimezone());
            return true;
        } catch (RuntimeException invalidSetting) {
            return false;
        }
    }
    public record Provider(
            @NotBlank @Pattern(regexp = "^(?i:kite|dhan)$") String historicalSelection,
            @Valid @NotNull Kite kite,
            @Valid @NotNull Dhan dhan
    ) {}

    public enum TimestampUnit { SECOND, MILLISECOND }
    public enum TimestampEpoch { UNIX_1970, EPOCH_1980 }
    public enum IntradayEndBoundary { INCLUSIVE, EXCLUSIVE }

    public record Dhan(
            boolean enabled,
            String accessToken,
            String timestampUnit,
            String timestampEpoch,
            String intradayEndBoundary,
            String requestTimezone,
            @Min(0) @Max(5) int maxRequestsPerSecond
    ) {}

    public record Kite(
            @NotBlank
            @Pattern(regexp = "^[^\\s'\"]+$", message = "must not contain whitespace or quote characters")
            String apiKey,
            @NotBlank
            @Pattern(regexp = "^[^\\s'\"]+$", message = "must not contain whitespace or quote characters")
            String apiSecret,
            @NotBlank String redirectUrl,
            @NotBlank String encryptionKey,
            @NotNull Duration sessionValidityBuffer,
            @Min(1) @Max(3) int maxWebsocketConnections,
            @Min(100) @Max(3000) int maxTokensPerConnection,
            boolean historicalApiEnabled,
            @Min(1) @Max(10) int historicalMaxRequestsPerSecond
    ) {}

    public record Ingestion(
            @Min(1) int workerThreads,
            @Min(1024) int ringBufferSize,
            @NotNull Duration idleTimeout,
            @NotNull Duration heartbeatInterval
    ) {}

    public record Buffer(
            @Min(500) int batchFlushSize,
            @NotNull Duration flushInterval
    ) {}

    public record Health(
            @NotNull Duration staleTickThreshold,
            @NotNull Duration reconnectBackoffMin,
            @NotNull Duration reconnectBackoffMax
    ) {}

    public record Historical(
            boolean enabled,
            @NotBlank String defaultInterval,
            @NotNull Underlying underlying,
            @NotNull Options options,
            @NotNull Futures futures,
            @NotNull Backfill backfill
    ) {}

    public record Underlying(boolean enabled) {}

    public record Options(
            boolean enabled,
            @NotNull java.util.List<String> underlyings
    ) {}

    public record Futures(boolean enabled) {}

    public record Backfill(
            @Min(1) @Max(100) int batchSize,
            @Min(1) @Max(10) int maxConcurrentRequests,
            @Min(0) @Max(10) int retryAttempts,
            @Min(1) @Max(100) int maxChunkDays
    ) {}
}