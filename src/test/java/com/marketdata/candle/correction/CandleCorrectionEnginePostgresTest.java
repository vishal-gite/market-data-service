package com.marketdata.candle.correction;

import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.repository.JdbcCandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.DockerClientFactory;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class CandleCorrectionEnginePostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private CandleRepository repository;
    private CandleCorrectionEngine transactionalEngine;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Candle correction integration test requires an available Docker daemon");
        }
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void setUp() {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()
        );
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe TEXT NOT NULL,
                    open_price NUMERIC NOT NULL,
                    high_price NUMERIC NOT NULL,
                    low_price NUMERIC NOT NULL,
                    close_price NUMERIC NOT NULL,
                    volume BIGINT NOT NULL,
                    open_interest BIGINT,
                    tick_count INTEGER NOT NULL,
                    is_closed BOOLEAN NOT NULL,
                    is_synthetic BOOLEAN NOT NULL,
                    data_source TEXT,
                    source_provider TEXT,
                    source_updated_at TIMESTAMPTZ,
                    canonical_instrument_id UUID,
                    correction_sequence INT NOT NULL DEFAULT 0,
                    PRIMARY KEY (bucket, instrument_token, timeframe)
                )
                """);
        jdbc.execute("""
                CREATE TABLE candle_corrections (
                    id UUID PRIMARY KEY,
                    instrument_token BIGINT NOT NULL,
                    bucket_start TIMESTAMPTZ NOT NULL,
                    timeframe TEXT NOT NULL,
                    old_close NUMERIC NOT NULL,
                    new_close NUMERIC NOT NULL,
                    reason TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL
                )
                """);
        jdbc.update("""
                INSERT INTO market_candles_1m (
                    bucket, instrument_token, timeframe, open_price, high_price, low_price,
                    close_price, volume, open_interest, tick_count, is_closed, is_synthetic
                ) VALUES (?, ?, ?, 10, 10, 10, 10, 100, 15, 10, TRUE, FALSE)
                """, Timestamp.from(Instant.parse("2026-11-11T06:59:00Z")),
                501L, TimeFrame.ONE_MINUTE.getCode());

        com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver canonicalIdResolver =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver.class);
        repository = org.mockito.Mockito.spy(new JdbcCandleRepository(
                new NamedParameterJdbcTemplate(dataSource), canonicalIdResolver,
                new com.marketdata.instrument.canonical.LiveMarketDataProvider(),
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class)
        ));
        CandleIntegrityValidator validator = mock(CandleIntegrityValidator.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository outboxRepository =
                mock(com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository.class);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        ProxyFactory proxyFactory = new ProxyFactory(engine);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice(new TransactionInterceptor(
                new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()
        ));
        transactionalEngine = (CandleCorrectionEngine) proxyFactory.getProxy();
    }

    @Test
    void auditInsertRollsBackWhenCandleUpdateFails() {
        Instant bucket = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucket, TimeFrame.ONE_MINUTE);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501, bucket.plusSeconds(30), new BigDecimal("11"),
                null, null, null, null, null, null,
                bucket.plusSeconds(30), TimestampSource.EXCHANGE_WIRE
        );
        doThrow(new IllegalStateException("injected candle update failure"))
                .when(repository).applyCorrection(org.mockito.ArgumentMatchers.any());

        assertThrows(IllegalStateException.class, () -> transactionalEngine.handleLateArrivingTick(tick, key));

        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM candle_corrections", Integer.class));
        BigDecimal unchangedHigh = jdbc.queryForObject(
                "SELECT high_price FROM market_candles_1m WHERE instrument_token = 501", BigDecimal.class
        );
        assertEquals(0, unchangedHigh.compareTo(BigDecimal.TEN));
    }
}
