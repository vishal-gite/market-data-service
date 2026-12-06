package com.marketdata.historical.client;

import com.marketdata.auth.service.KiteAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "kite", matchIfMissing = true)
public class KiteHistoricalClientImpl implements HistoricalMarketDataProvider {

    private static final Logger log = LoggerFactory.getLogger(KiteHistoricalClientImpl.class);
    private static final DateTimeFormatter KITE_TIMESTAMP_FORMAT =
            new DateTimeFormatterBuilder()
                    .appendPattern("yyyy-MM-dd'T'HH:mm:ss")
                    .appendOffset("+HHMM", "Z")
                    .toFormatter();
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    private final KiteAuthService authService;
    private final HistoricalRateLimiter rateLimiter;
    private final ApplicationProperties properties;
    private final HistoricalApiClientFactory historicalApiClientFactory;

    public KiteHistoricalClientImpl(
            KiteAuthService authService,
            HistoricalRateLimiter rateLimiter,
            ApplicationProperties properties,
            HistoricalApiClientFactory historicalApiClientFactory
    ) {
        this.authService = authService;
        this.rateLimiter = rateLimiter;
        this.properties = properties;
        this.historicalApiClientFactory = historicalApiClientFactory;
    }

    @Override
    public List<HistoricalCandleRecord> fetchCandles(
            long instrumentToken,
            Instant from,
            Instant to,
            HistoricalInterval interval,
            boolean continuous,
            boolean fetchOpenInterest
    ) {
        if (!properties.historical().enabled() || !properties.provider().kite().historicalApiEnabled()) {
            throw new HistoricalClientException("Kite historical data is disabled in application properties");
        }

        String decryptedToken = authService.getValidDecryptedAccessToken()
                .orElseThrow(() -> new HistoricalClientException("Cannot query Historical API: No valid active session token"));

        rateLimiter.acquirePermit();

        KiteConnect kiteConnect = new KiteConnect(properties.provider().kite().apiKey());
        kiteConnect.setAccessToken(decryptedToken);

        Date fromDate = toKiteDate(from);
        Date toDate = toKiteDate(to);
        String tokenStr = String.valueOf(instrumentToken);

        try {
            log.debug("Invoking Kite Historical API: token={}, interval={}, from={}, to={}",
                    instrumentToken, interval.getKiteValue(), from, to);

            HistoricalData rawData = historicalApiClientFactory.getHistoricalData(
                    kiteConnect,
                    fromDate,
                    toDate,
                    tokenStr,
                    interval.getKiteValue(),
                    continuous,
                    fetchOpenInterest
            );

            return mapToHistoricalCandles(instrumentToken, interval, rawData, fetchOpenInterest);
        } catch (KiteException ke) {
            log.error("Kite API Exception while querying historical data: Code={}, Message={}", ke.code, ke.message);
            boolean retryable = ke.code == 429 || ke.code >= 500;
            throw new HistoricalClientException(String.format("Broker rejected historical request (%d): %s", ke.code, ke.message), ke, retryable);
        } catch (IOException ioe) {
            log.error("Network IO Exception contacting Kite historical endpoint for token: {}", instrumentToken, ioe);
            throw new HistoricalClientException("Network failure contacting broker historical endpoint: " + ioe.getMessage(), ioe, true);
        }
    }

    @Override
    public boolean isEntitlementActive() {
        return properties.historical().enabled()
                && properties.provider().kite().historicalApiEnabled()
                && authService.getValidDecryptedAccessToken().isPresent();
    }

    @Override
    public com.marketdata.instrument.canonical.ProviderName providerName() {
        return com.marketdata.instrument.canonical.ProviderName.KITE;
    }

    private List<HistoricalCandleRecord> mapToHistoricalCandles(
            long instrumentToken,
            HistoricalInterval interval,
            HistoricalData data,
            boolean fetchOpenInterest
    ) {
        if (data == null || data.dataArrayList == null || data.dataArrayList.isEmpty()) {
            return Collections.emptyList();
        }

        List<HistoricalCandleRecord> records = new ArrayList<>(data.dataArrayList.size());

        for (HistoricalData item : data.dataArrayList) {
            try {
                if (item.timeStamp == null || item.timeStamp.isBlank()) {
                    throw new IllegalArgumentException("Received empty or null timestamp string from broker");
                }

                Instant bucketStart = KITE_TIMESTAMP_FORMAT.parse(item.timeStamp, Instant::from);
                Instant bucketEnd = bucketStart.plus(interval.getIntervalDuration());

                HistoricalCandleRecord record = new HistoricalCandleRecord(
                        instrumentToken,
                        bucketStart,
                        bucketEnd,
                        interval,
                        BigDecimal.valueOf(item.open),
                        BigDecimal.valueOf(item.high),
                        BigDecimal.valueOf(item.low),
                        BigDecimal.valueOf(item.close),
                        item.volume,
                        fetchOpenInterest ? item.oi : null
                );
                records.add(record);
            } catch (Exception e) {
                // STRICT INTEGRITY: Throw exception on malformed payload to prevent silent partial data ingestion
                log.error("CRITICAL: Corrupt candle element received for token {}: timestamp='{}', reason={}",
                        instrumentToken, item.timeStamp, e.getMessage());
                throw new HistoricalClientException("Malformed historical candle payload received from broker: " + e.getMessage(), e);
            }
        }

        return records;
    }

    private Date toKiteDate(Instant timestamp) {
        // Kite's SDK formats Date in the JVM zone, but the API expects exchange-local wall time.
        LocalDateTime exchangeLocalTime = timestamp.atZone(MARKET_ZONE).toLocalDateTime();
        return Date.from(exchangeLocalTime.atZone(ZoneId.systemDefault()).toInstant());
    }
}