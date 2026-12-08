package com.marketdata.calendar.repository;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialSessionType;
import com.marketdata.calendar.model.SpecialTradingSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Task 2.9: special_trading_sessions.session_type must round-trip correctly, and a null
 * pre_open_start (e.g. an EARLY_CLOSURE session that only curates a shortened close) must not
 * throw on save or read.
 */
class JdbcTradingCalendarRepositoryIntegrationTest {

    private static PostgreSQLContainer<?> postgres;
    private static JdbcTradingCalendarRepository repository;

    @BeforeAll
    static void startPostgresAndCreateSchema() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Trading calendar repository integration test requires an available Docker daemon");
        }
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()
        );
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        jdbcTemplate.execute("""
                CREATE TABLE special_trading_sessions (
                    session_date DATE PRIMARY KEY,
                    pre_open_start TIME,
                    trading_start TIME NOT NULL,
                    trading_end TIME NOT NULL,
                    reason TEXT,
                    affected_segments TEXT[] NOT NULL,
                    session_type VARCHAR(16) NOT NULL DEFAULT 'MUHURAT'
                )
                """);
        repository = new JdbcTradingCalendarRepository(new NamedParameterJdbcTemplate(jdbcTemplate));
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    void muhuratSessionWithPreOpenStartRoundTripsSessionType() {
        SpecialTradingSession muhurat = new SpecialTradingSession(
                LocalDate.of(2026, 11, 8), LocalTime.of(18, 0), LocalTime.of(18, 15), LocalTime.of(19, 15),
                "Diwali Muhurat Trading", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.MUHURAT
        );

        repository.saveSpecialSessions(List.of(muhurat));
        Optional<SpecialTradingSession> found = repository.findSpecialSession(LocalDate.of(2026, 11, 8));

        assertTrue(found.isPresent());
        assertEquals(SpecialSessionType.MUHURAT, found.get().sessionType());
        assertEquals(LocalTime.of(18, 0), found.get().preOpenStart());
    }

    @Test
    void earlyClosureSessionWithNullPreOpenStartSavesAndReadsWithoutThrowing() {
        SpecialTradingSession earlyClosure = new SpecialTradingSession(
                LocalDate.of(2026, 12, 1), null, LocalTime.of(9, 15), LocalTime.of(13, 0),
                "Shortened settlement-related session", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.EARLY_CLOSURE
        );

        repository.saveSpecialSessions(List.of(earlyClosure));
        Optional<SpecialTradingSession> found = repository.findSpecialSession(LocalDate.of(2026, 12, 1));

        assertTrue(found.isPresent());
        assertEquals(SpecialSessionType.EARLY_CLOSURE, found.get().sessionType());
        assertNull(found.get().preOpenStart());
        assertEquals(LocalTime.of(13, 0), found.get().regularTradingEnd());
    }
}
