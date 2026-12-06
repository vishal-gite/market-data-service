package com.marketdata.instrument.canonical;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * R21 regression, against the real Postgres write path (not the in-memory
 * {@link FakeMappingRepositories} test double): a re-registration of an
 * already-known canonical instrument must refresh its mutable operational
 * fields (lot size, tick size, trading symbol, status, contract-valid-to)
 * rather than silently freezing them at their first-registered values via
 * the {@code ON CONFLICT ... DO NOTHING} insert path.
 */
class JdbcCanonicalInstrumentRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcCanonicalInstrumentRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Canonical instrument repository integration test requires an available Docker daemon");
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
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()
        );
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("""
                CREATE TABLE canonical_instruments (
                    canonical_instrument_id UUID NOT NULL PRIMARY KEY,
                    instrument_class VARCHAR(16) NOT NULL,
                    underlying VARCHAR(64),
                    expiry_date DATE,
                    strike_price NUMERIC(18, 6),
                    option_type VARCHAR(2),
                    exchange VARCHAR(16) NOT NULL,
                    segment VARCHAR(16) NOT NULL,
                    lot_size INTEGER NOT NULL,
                    tick_size NUMERIC(18, 6) NOT NULL,
                    trading_symbol VARCHAR(64) NOT NULL,
                    status VARCHAR(16) NOT NULL,
                    contract_valid_from DATE,
                    contract_valid_to DATE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """);
        repository = new JdbcCanonicalInstrumentRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    private static CanonicalInstrument niftyOption(UUID id, int lotSize, CanonicalInstrumentStatus status, Instant updatedAt) {
        return new CanonicalInstrument(
                id, InstrumentClass.OPTION, "NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000),
                com.marketdata.instrument.model.OptionType.CE, "NFO", "NFO-OPT", lotSize, BigDecimal.valueOf(0.05),
                "NIFTY24DEC22000CE", status, LocalDate.of(2024, 1, 1), LocalDate.of(2024, 12, 26),
                Instant.parse("2024-01-01T00:00:00Z"), updatedAt
        );
    }

    @Test
    void reRegistrationRefreshesLotSizeInsteadOfFreezingIt() {
        UUID id = UUID.randomUUID();
        boolean firstInsert = repository.upsertIfAbsent(
                niftyOption(id, 50, CanonicalInstrumentStatus.ACTIVE, Instant.parse("2024-06-01T00:00:00Z")));
        assertThat(firstInsert).isTrue();

        boolean secondInsert = repository.upsertIfAbsent(
                niftyOption(id, 75, CanonicalInstrumentStatus.ACTIVE, Instant.parse("2024-07-01T00:00:00Z")));

        assertThat(secondInsert).isFalse();
        CanonicalInstrument persisted = repository.findById(id).orElseThrow();
        assertThat(persisted.lotSize()).isEqualTo(75);
        assertThat(persisted.updatedAt()).isEqualTo(Instant.parse("2024-07-01T00:00:00Z"));
        // Identity fields must remain untouched.
        assertThat(persisted.underlying()).isEqualTo("NIFTY");
        assertThat(persisted.contractValidFrom()).isEqualTo(LocalDate.of(2024, 1, 1));
    }

    @Test
    void reRegistrationWithIdenticalValuesDoesNotBumpUpdatedAt() {
        UUID id = UUID.randomUUID();
        Instant firstUpdatedAt = Instant.parse("2024-06-01T00:00:00Z");
        repository.upsertIfAbsent(niftyOption(id, 50, CanonicalInstrumentStatus.ACTIVE, firstUpdatedAt));

        repository.upsertIfAbsent(niftyOption(id, 50, CanonicalInstrumentStatus.ACTIVE, Instant.parse("2024-07-01T00:00:00Z")));

        CanonicalInstrument persisted = repository.findById(id).orElseThrow();
        assertThat(persisted.lotSize()).isEqualTo(50);
        assertThat(persisted.updatedAt()).isEqualTo(firstUpdatedAt);
    }

    @Test
    void statusChangeIsAlsoRefreshedOnReRegistration() {
        UUID id = UUID.randomUUID();
        repository.upsertIfAbsent(niftyOption(id, 50, CanonicalInstrumentStatus.ACTIVE, Instant.parse("2024-06-01T00:00:00Z")));

        repository.upsertIfAbsent(niftyOption(id, 50, CanonicalInstrumentStatus.DELISTED, Instant.parse("2024-12-27T00:00:00Z")));

        CanonicalInstrument persisted = repository.findById(id).orElseThrow();
        assertThat(persisted.status()).isEqualTo(CanonicalInstrumentStatus.DELISTED);
    }
}
