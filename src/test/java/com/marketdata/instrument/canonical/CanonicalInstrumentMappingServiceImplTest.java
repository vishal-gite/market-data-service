package com.marketdata.instrument.canonical;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import com.marketdata.instrument.model.OptionType;

/**
 * Unit tests for {@link CanonicalInstrumentMappingServiceImpl} covering all 10
 * mandated Phase 1 scenarios, backed by {@link FakeMappingRepositories} instead
 * of Testcontainers (Phase 0 found Docker/Testcontainers unreliable in this
 * environment; these tests exercise the exact same service-layer logic that the
 * real Jdbc repositories would be driven through).
 */
class CanonicalInstrumentMappingServiceImplTest {

    private FakeMappingRepositories.CanonicalInstruments canonicalRepo;
    private FakeMappingRepositories.ProviderMappings mappingRepo;
    private RecordingEventPublisher eventPublisher;
    private CanonicalInstrumentMappingServiceImpl service;

    @BeforeEach
    void setUp() {
        canonicalRepo = new FakeMappingRepositories.CanonicalInstruments();
        mappingRepo = new FakeMappingRepositories.ProviderMappings();
        eventPublisher = new RecordingEventPublisher();
        service = new CanonicalInstrumentMappingServiceImpl(canonicalRepo, mappingRepo, eventPublisher);
    }

    private static CanonicalInstrumentAttributes niftyIndex() {
        return new CanonicalInstrumentAttributes(
                InstrumentClass.INDEX, "NIFTY 50", null, null, null,
                "NSE", "INDICES", 1, BigDecimal.valueOf(0.05), "NIFTY 50", null, null);
    }

    private static CanonicalInstrumentAttributes niftyOption(LocalDate expiry, BigDecimal strike, OptionType type) {
        return new CanonicalInstrumentAttributes(
                InstrumentClass.OPTION, "NIFTY", expiry, strike, type,
                "NFO", "NFO-OPT", 50, BigDecimal.valueOf(0.05),
                "NIFTY" + expiry + strike + type, null, expiry);
    }

    private static MappingRegistrationRequest request(ProviderName provider, String token, CanonicalInstrumentAttributes attrs) {
        return new MappingRegistrationRequest(provider, token, attrs, MappingSource.INSTRUMENT_MASTER_SYNC);
    }

    // 1. Multiple providers mapping to one canonical instrument.
    @Test
    void multipleProvidersResolveToTheSameCanonicalInstrument() {
        CanonicalInstrumentAttributes attrs = niftyIndex();
        MappingRegistrationResult kiteResult = service.registerMapping(request(ProviderName.KITE, "256265", attrs));
        MappingRegistrationResult dhanResult = service.registerMapping(request(ProviderName.DHAN, "13", attrs));
        MappingRegistrationResult angelResult = service.registerMapping(request(ProviderName.ANGEL_ONE, "99926000", attrs));

        UUID canonicalId = kiteResult.canonicalInstrument().canonicalInstrumentId();
        assertThat(dhanResult.canonicalInstrument().canonicalInstrumentId()).isEqualTo(canonicalId);
        assertThat(angelResult.canonicalInstrument().canonicalInstrumentId()).isEqualTo(canonicalId);
        assertThat(canonicalRepo.findAll()).hasSize(1);

        assertThat(service.resolveCanonicalId(ProviderName.KITE, "256265", Instant.now())).contains(canonicalId);
        assertThat(service.resolveCanonicalId(ProviderName.DHAN, "13", Instant.now())).contains(canonicalId);
        assertThat(service.resolveCanonicalId(ProviderName.ANGEL_ONE, "99926000", Instant.now())).contains(canonicalId);
    }

    // 2. Unknown provider token.
    @Test
    void unknownProviderTokenResolvesToEmpty() {
        service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "999999", Instant.now())).isEmpty();
        assertThat(service.resolveCanonicalId(ProviderName.DHAN, "256265", Instant.now())).isEmpty();
    }

    // 3. Duplicate mapping.
    @Test
    void duplicateMappingRegistrationIsIdempotent() {
        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        MappingRegistrationResult second = service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));

        assertTrue(first.isNewMappingVersion());
        assertFalse(second.isNewMappingVersion());
        assertThat(second.mapping().mappingVersion()).isEqualTo(first.mapping().mappingVersion());
        assertThat(mappingRepo.findMappingHistory(ProviderName.KITE, "256265")).hasSize(1);
        assertThat(eventPublisher.events).hasSize(1);
    }

    // R21 regression: lot-size (and other mutable operational fields) must not be frozen at
    // first-registration values when a later re-sync reports an updated value for the same
    // logical (identity-unchanged) contract.
    @Test
    void reRegistrationRefreshesMutableFieldsLikeLotSizeInsteadOfFreezingThem() {
        CanonicalInstrumentAttributes original = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE);
        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "111", original));
        UUID canonicalId = first.canonicalInstrument().canonicalInstrumentId();
        assertThat(first.canonicalInstrument().lotSize()).isEqualTo(50);
        assertTrue(first.isNewCanonicalInstrument());

        CanonicalInstrumentAttributes revisedLotSize = new CanonicalInstrumentAttributes(
                original.instrumentClass(), original.underlying(), original.expiryDate(), original.strikePrice(),
                original.optionType(), original.exchange(), original.segment(), 75, original.tickSize(),
                original.tradingSymbol(), original.contractValidFrom(), original.contractValidTo());
        MappingRegistrationResult second = service.registerMapping(request(ProviderName.KITE, "111", revisedLotSize));

        assertThat(second.canonicalInstrument().canonicalInstrumentId()).isEqualTo(canonicalId);
        assertFalse(second.isNewCanonicalInstrument());
        assertThat(second.canonicalInstrument().lotSize()).isEqualTo(75);
        // The repository itself, not just the in-request result, must reflect the refreshed value.
        assertThat(canonicalRepo.findById(canonicalId).orElseThrow().lotSize()).isEqualTo(75);
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "111", Instant.now())).contains(canonicalId);
    }

    // 4. Invalid mapping.
    @Test
    void invalidMappingIsPersistedForAuditButNeverResolvable() {
        CanonicalInstrumentAttributes invalidOption = new CanonicalInstrumentAttributes(
                InstrumentClass.OPTION, "NIFTY", null, null, null,
                "NFO", "NFO-OPT", 0, BigDecimal.ZERO, "", null, null);

        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "888", invalidOption));

        assertThat(result.mapping().validationStatus()).isEqualTo(ValidationStatus.INVALID);
        assertThat(result.mapping().canonicalInstrumentId()).isNull();
        assertThat(result.mapping().validationViolations()).isNotEmpty();
        assertFalse(result.isNewCanonicalInstrument());
        assertThat(canonicalRepo.findAll()).isEmpty();
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "888", Instant.now())).isEmpty();
    }

    // 5. Mapping update (token remapped to a different canonical instrument).
    @Test
    void mappingUpdateSupersedesThePriorActiveMapping() {
        CanonicalInstrumentAttributes optionA = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE);
        CanonicalInstrumentAttributes optionB = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(23000), OptionType.CE);

        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "12345", optionA));
        MappingRegistrationResult updated = service.registerMapping(request(ProviderName.KITE, "12345", optionB));

        assertTrue(updated.isNewMappingVersion());
        assertThat(updated.mapping().mappingVersion()).isEqualTo(first.mapping().mappingVersion() + 1);
        assertThat(updated.canonicalInstrument().canonicalInstrumentId()).isNotEqualTo(first.canonicalInstrument().canonicalInstrumentId());

        List<ProviderInstrumentMapping> history = mappingRepo.findMappingHistory(ProviderName.KITE, "12345");
        assertThat(history).hasSize(2);
        assertThat(history.get(0).mappingStatus()).isEqualTo(MappingStatus.SUPERSEDED);
        assertThat(history.get(0).effectiveTo()).isNotNull();
        assertThat(history.get(1).mappingStatus()).isEqualTo(MappingStatus.ACTIVE);

        assertThat(service.resolveCanonicalId(ProviderName.KITE, "12345", Instant.now()))
                .contains(updated.canonicalInstrument().canonicalInstrumentId());
    }

    // 6. Mapping version transition (explicit version-number progression check).
    @Test
    void mappingVersionsIncreaseMonotonicallyAcrossTransitions() {
        CanonicalInstrumentAttributes attrs = niftyIndex();
        long v1 = service.registerMapping(request(ProviderName.KITE, "256265", attrs)).mapping().mappingVersion();

        CanonicalInstrumentAttributes changedLotSize = new CanonicalInstrumentAttributes(
                InstrumentClass.INDEX, "NIFTY 50 BANK", null, null, null,
                "NSE", "INDICES", 1, BigDecimal.valueOf(0.05), "NIFTY BANK", null, null);
        long v2 = service.registerMapping(request(ProviderName.KITE, "256265", changedLotSize)).mapping().mappingVersion();

        assertThat(v2).isEqualTo(v1 + 1);
    }

    // 7. Expiry transition (an active mapping's effectiveTo window gating resolution).
    @Test
    void expiredMappingIsNoLongerResolvable() {
        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        Instant past = Instant.now().minusSeconds(3600);
        Instant future = Instant.now().plusSeconds(3600);

        assertThat(service.resolveCanonicalId(ProviderName.KITE, "256265", future)).isPresent();

        mappingRepo.closeMapping(result.mapping().id(), past, MappingStatus.EXPIRED);
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "256265", future)).isEmpty();
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "256265", past.minusSeconds(1))).isEmpty();
    }

    // R5 regression: resolving a timestamp that predates a remap must return the OLD
    // (now-superseded) canonical id, not empty and not the NEW one -- the exact point-in-time
    // correctness gap found by the Pre-Phase-3 audit (resolveCanonicalId previously only ever
    // consulted the currently-active mapping row).
    @Test
    void resolvingAsOfBeforeARemapReturnsTheSupersededCanonicalIdNotEmptyOrTheNewOne() {
        CanonicalInstrumentAttributes optionA = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE);
        CanonicalInstrumentAttributes optionB = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(23000), OptionType.CE);

        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "12345", optionA));
        Instant beforeRemap = Instant.now();
        // Ensure strictly-increasing timestamps so the historical window boundary is unambiguous.
        try {
            Thread.sleep(5);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        MappingRegistrationResult updated = service.registerMapping(request(ProviderName.KITE, "12345", optionB));

        UUID oldCanonicalId = first.canonicalInstrument().canonicalInstrumentId();
        UUID newCanonicalId = updated.canonicalInstrument().canonicalInstrumentId();
        assertThat(oldCanonicalId).isNotEqualTo(newCanonicalId);

        assertThat(service.resolveCanonicalId(ProviderName.KITE, "12345", beforeRemap)).contains(oldCanonicalId);
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "12345", Instant.now())).contains(newCanonicalId);
    }

    // R5 regression: a REVOKED historical mapping row must never resolve, even if its recorded
    // validity window would otherwise cover the requested asOf timestamp.
    @Test
    void revokedHistoricalMappingNeverResolvesEvenIfItsValidityWindowCoversAsOf() {
        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        Instant asOfWithinOriginalWindow = result.mapping().effectiveFrom().plusSeconds(1);

        mappingRepo.closeMapping(result.mapping().id(), Instant.now().plusSeconds(3600), MappingStatus.REVOKED);

        assertThat(service.resolveCanonicalId(ProviderName.KITE, "256265", asOfWithinOriginalWindow)).isEmpty();
    }

    // Part 1 residual remediation (item 1): an A -> B -> A mapping-validity transition is
    // invisible to a two-endpoint check (both endpoints resolve to A), but must still be
    // detected because B was genuinely in effect for part of the range.
    @Test
    void resolveDistinctCanonicalIdsOverlappingDetectsAnIntermediateTransitionInvisibleToEndpoints() throws InterruptedException {
        CanonicalInstrumentAttributes optionA = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE);
        CanonicalInstrumentAttributes optionB = niftyOption(LocalDate.of(2024, 12, 26), BigDecimal.valueOf(23000), OptionType.CE);

        Instant rangeStart = Instant.now();
        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "55555", optionA));
        Thread.sleep(5);
        MappingRegistrationResult middle = service.registerMapping(request(ProviderName.KITE, "55555", optionB));
        Thread.sleep(5);
        MappingRegistrationResult revertedToA = service.registerMapping(request(ProviderName.KITE, "55555", optionA));
        Thread.sleep(5);
        Instant rangeEnd = Instant.now();

        UUID idA = first.canonicalInstrument().canonicalInstrumentId();
        UUID idB = middle.canonicalInstrument().canonicalInstrumentId();
        assertThat(revertedToA.canonicalInstrument().canonicalInstrumentId()).isEqualTo(idA);
        assertThat(idA).isNotEqualTo(idB);

        // Endpoints alone would both resolve to A -- confirm the harder, more informative
        // full-history check actually surfaces B as well.
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "55555", rangeStart)).contains(idA);
        assertThat(service.resolveCanonicalId(ProviderName.KITE, "55555", rangeEnd)).contains(idA);

        List<UUID> overlapping = service.resolveDistinctCanonicalIdsOverlapping(
                ProviderName.KITE, "55555", rangeStart, rangeEnd);
        assertThat(overlapping).containsExactlyInAnyOrder(idA, idB);
    }

    @Test
    void resolveDistinctCanonicalIdsOverlappingReturnsSingleIdWhenNoTransitionOccurred() {
        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "66666", niftyIndex()));
        UUID canonicalId = result.canonicalInstrument().canonicalInstrumentId();
        Instant from = result.mapping().effectiveFrom().minusSeconds(10);
        Instant to = Instant.now().plusSeconds(10);

        assertThat(service.resolveDistinctCanonicalIdsOverlapping(ProviderName.KITE, "66666", from, to))
                .containsExactly(canonicalId);
    }

    @Test
    void resolveDistinctCanonicalIdsOverlappingReturnsEmptyWhenNothingOverlapsTheRange() {
        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "77777", niftyIndex()));
        Instant longBeforeMapping = result.mapping().effectiveFrom().minusSeconds(3600);
        Instant stillBeforeMapping = result.mapping().effectiveFrom().minusSeconds(1800);

        assertThat(service.resolveDistinctCanonicalIdsOverlapping(
                ProviderName.KITE, "77777", longBeforeMapping, stillBeforeMapping)).isEmpty();
    }

    // 8. Concurrent mapping reads and updates.
    @Test
    void concurrentRegistrationsOfTheSameKeyProduceAConsistentVersionSequence() throws InterruptedException {
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();

        // Each thread registers a genuinely DIFFERENT instrument (distinct trading
        // symbol -> distinct canonical id) against the SAME (provider, token), i.e.
        // a burst of concurrent "remap this token" updates -- the real-world race
        // this mandate scenario targets, rather than concurrent idempotent duplicates.
        for (int i = 0; i < threads; i++) {
            int lotSize = 50 + i;
            String tradingSymbol = "NIFTY-VARIANT-" + i;
            pool.submit(() -> {
                try {
                    go.await();
                    CanonicalInstrumentAttributes attrs = new CanonicalInstrumentAttributes(
                            InstrumentClass.INDEX, "NIFTY 50", null, null, null,
                            "NSE", "INDICES", lotSize, BigDecimal.valueOf(0.05), tradingSymbol, null, null);
                    service.registerMapping(request(ProviderName.KITE, "256265", attrs));
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    ready.countDown();
                }
            });
        }
        go.countDown();
        assertTrue(ready.await(30, TimeUnit.SECONDS));
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));

        assertThat(errors.get()).isZero();
        List<ProviderInstrumentMapping> history = mappingRepo.findMappingHistory(ProviderName.KITE, "256265");
        List<Long> versions = history.stream().map(ProviderInstrumentMapping::mappingVersion).sorted().toList();
        List<Long> expected = IntStream.rangeClosed(1, threads).mapToObj(Long::valueOf).toList();
        assertThat(versions).isEqualTo(expected);
        // Exactly one ACTIVE row and all others SUPERSEDED -- no lost updates, no
        // double-active rows despite 16 threads racing on the identical key.
        assertThat(history.stream().filter(m -> m.effectiveTo() == null).toList()).hasSize(1);
        assertThat(history.stream().filter(m -> m.mappingStatus() == MappingStatus.SUPERSEDED).toList()).hasSize(threads - 1);
    }

    // 9. Java-Rust mapping synchronization (snapshot/delta correctness + event publication).
    @Test
    void fullSnapshotAndIncrementalDeltaStayConsistentAcrossRegistrations() {
        service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        MappingSnapshot afterFirst = service.buildFullSnapshot();
        assertThat(afterFirst.entries()).hasSize(1);
        long baseVersion = afterFirst.version();

        service.registerMapping(request(ProviderName.DHAN, "13", niftyIndex()));
        Optional<MappingDelta> delta = service.buildDeltaSince(baseVersion);
        assertThat(delta).isPresent();
        assertThat(delta.get().entries()).hasSize(1);
        assertThat(delta.get().entries().get(0).provider()).isEqualTo(ProviderName.DHAN);
        assertThat(delta.get().newVersion()).isGreaterThan(baseVersion);

        MappingSnapshot afterSecond = service.buildFullSnapshot();
        assertThat(afterSecond.entries()).hasSize(2);
        assertThat(service.buildDeltaSince(afterSecond.version())).isEmpty();

        assertThat(eventPublisher.events).hasSize(2);
    }

    // 10. Restart and snapshot recovery (a freshly constructed service instance,
    // sharing the same backing repositories, must reproduce identical resolution
    // behaviour -- simulating process restart against durable storage).
    @Test
    void afterSimulatedRestartTheNewServiceInstanceResolvesIdentically() {
        MappingRegistrationResult result = service.registerMapping(request(ProviderName.KITE, "256265", niftyIndex()));
        long versionBeforeRestart = service.currentSyncVersion();

        // Simulate restart: a brand-new service instance wired to the same repositories.
        CanonicalInstrumentMappingServiceImpl restarted =
                new CanonicalInstrumentMappingServiceImpl(canonicalRepo, mappingRepo, new RecordingEventPublisher());

        assertThat(restarted.currentSyncVersion()).isEqualTo(versionBeforeRestart);
        assertThat(restarted.resolveCanonicalId(ProviderName.KITE, "256265", Instant.now()))
                .contains(result.canonicalInstrument().canonicalInstrumentId());
        assertThat(restarted.buildFullSnapshot().entries()).hasSize(1);
    }

    private static final class RecordingEventPublisher implements ApplicationEventPublisher {
        private final List<Object> events = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void publishEvent(Object event) {
            events.add(event);
        }
    }
}
