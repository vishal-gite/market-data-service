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

        MappingRegistrationResult first = service.registerMapping(request(ProviderName.KITE, "55555", optionA));
        Instant rangeStart = first.mapping().effectiveFrom();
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

    // ---------------------------------------------------------------------------------------
    // R1.03: resolveMappingCoverage -- continuous, unambiguous point-in-time coverage across a
    // full requested interval (distinct from the distinct-ids-only check above).
    // ---------------------------------------------------------------------------------------

    private ProviderInstrumentMapping rawMapping(
            ProviderName provider, String token, UUID canonicalId, long version,
            Instant from, Instant to, MappingStatus status) {
        return new ProviderInstrumentMapping(
                0L, provider, token, canonicalId, "NFO", "NFO-OPT", version, from, to,
                MappingSource.INSTRUMENT_MASTER_SYNC, status, ValidationStatus.VALID, List.of(), Instant.now());
    }

    // 1. One valid mapping covering the complete requested interval.
    @Test
    void coverageFullyResolvedWhenOneMappingCoversTheWholeInterval() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa1", canonicalId, 1,
                from.minusSeconds(10), to.plusSeconds(10), MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa1", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.FULLY_RESOLVED);
        assertThat(result.canonicalInstrumentId()).isEqualTo(canonicalId);
    }

    // 2. Multiple adjacent mappings covering the complete interval with the same canonical id.
    @Test
    void coverageFullyResolvedWhenAdjacentMappingsWithTheSameIdCoverTheWholeInterval() {
        Instant from = Instant.now();
        Instant mid = from.plusSeconds(500);
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa2", canonicalId, 1, from, mid, MappingStatus.SUPERSEDED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa2", canonicalId, 2, mid, to, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa2", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.FULLY_RESOLVED);
        assertThat(result.canonicalInstrumentId()).isEqualTo(canonicalId);
    }

    // 3. A -> unmapped -> A: the exact gap a distinct-ids-only check cannot detect.
    @Test
    void coverageDetectsAnUnmappedGapEvenWhenBothSidesShareTheSameCanonicalId() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        // A: [from, from+300). Gap: [from+300, from+700). A again: [from+700, to).
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa3", canonicalId, 1,
                from, from.plusSeconds(300), MappingStatus.SUPERSEDED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa3", canonicalId, 2,
                from.plusSeconds(700), to, MappingStatus.ACTIVE));

        // The weaker, distinct-ids-only check sees exactly one id and would (incorrectly, if
        // used alone) appear fully resolved.
        assertThat(service.resolveDistinctCanonicalIdsOverlapping(ProviderName.KITE, "aaa3", from, to))
                .containsExactly(canonicalId);

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa3", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_CONTINUOUS_MAPPING);
        assertThat(result.canonicalInstrumentId()).isNull();
    }

    // 4. A -> B -> A: sequential, continuous, but ambiguous (more than one identity truly held).
    @Test
    void coverageDetectsASequentialIdentityTransitionEvenWithNoGap() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa4", idA, 1, from, from.plusSeconds(300), MappingStatus.SUPERSEDED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa4", idB, 2, from.plusSeconds(300), from.plusSeconds(700), MappingStatus.SUPERSEDED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa4", idA, 3, from.plusSeconds(700), to, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa4", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.AMBIGUOUS_MULTIPLE_IDENTITIES);
        assertThat(result.canonicalInstrumentId()).isNull();
        assertThat(result.distinctCanonicalIds()).containsExactlyInAnyOrder(idA, idB);
    }

    // 5. An unmapped interval before the first valid mapping.
    @Test
    void coverageDetectsAnUnmappedIntervalBeforeTheFirstMapping() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa5", canonicalId, 1,
                from.plusSeconds(400), to, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa5", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_CONTINUOUS_MAPPING);
    }

    // 6. An unmapped interval after the last valid mapping.
    @Test
    void coverageDetectsAnUnmappedIntervalAfterTheLastMapping() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa6", canonicalId, 1,
                from, to.minusSeconds(400), MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa6", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_CONTINUOUS_MAPPING);
    }

    // 7. Overlapping mappings pointing to conflicting canonical identities (a genuine data
    // error, never legitimately produced by registerMapping, but must still be surfaced rather
    // than silently picking one).
    @Test
    void coverageDetectsOverlappingMappingsWithConflictingCanonicalIdentities() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa7", idA, 1, from, from.plusSeconds(600), MappingStatus.ACTIVE));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa7", idB, 2, from.plusSeconds(400), to, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa7", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.AMBIGUOUS_MULTIPLE_IDENTITIES);
        assertThat(result.distinctCanonicalIds()).containsExactlyInAnyOrder(idA, idB);
    }

    // 8. Revoked mappings must never contribute to coverage, even if their window would
    // otherwise fill a gap.
    @Test
    void coverageTreatsARevokedMappingAsNoCoverageEvenIfItsWindowWouldOtherwiseFillAGap() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa8", canonicalId, 1, from, from.plusSeconds(400), MappingStatus.SUPERSEDED));
        // This would close the gap if honored, but it is REVOKED -- must not count.
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa8", canonicalId, 2, from.plusSeconds(400), from.plusSeconds(700), MappingStatus.REVOKED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa8", canonicalId, 3, from.plusSeconds(700), to, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(ProviderName.KITE, "aaa8", from, to);

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_CONTINUOUS_MAPPING);
    }

    // 9. Provider instrument token reuse: the SAME provider token is remapped to a genuinely
    // different canonical instrument after the first contract's validity window ends, with no
    // gap -- a legitimate A -> B transition (not ambiguous, since B alone covers its segment and
    // no part of the range is covered by both).
    @Test
    void coverageResolvesATokenReuseTransitionAsFullyResolvedPerSubIntervalButAmbiguousOverall() {
        Instant from = Instant.now();
        Instant mid = from.plusSeconds(500);
        Instant to = from.plusSeconds(1000);
        UUID expiredContractId = UUID.randomUUID();
        UUID newContractId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa9", expiredContractId, 1, from, mid, MappingStatus.SUPERSEDED));
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa9", newContractId, 2, mid, to, MappingStatus.ACTIVE));

        // Querying only the reused-token segment after the reuse is fully resolved to the new
        // contract's identity.
        MappingCoverageResult afterReuse = service.resolveMappingCoverage(ProviderName.KITE, "aaa9", mid, to);
        assertThat(afterReuse.status()).isEqualTo(MappingCoverageStatus.FULLY_RESOLVED);
        assertThat(afterReuse.canonicalInstrumentId()).isEqualTo(newContractId);

        // Querying the whole range spanning the reuse correctly reports the ambiguity rather
        // than silently picking either contract's identity.
        MappingCoverageResult wholeRange = service.resolveMappingCoverage(ProviderName.KITE, "aaa9", from, to);
        assertThat(wholeRange.status()).isEqualTo(MappingCoverageStatus.AMBIGUOUS_MULTIPLE_IDENTITIES);
    }

    // 10. Expired derivative contracts: a query entirely after contractValidTo/effectiveTo with
    // no replacement mapping must be unresolved, not silently resolved to the expired contract.
    @Test
    void coverageIsUnresolvedForARangeEntirelyAfterAnExpiredContractWithNoReplacement() {
        Instant from = Instant.now();
        Instant contractEnd = from.plusSeconds(300);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa10", canonicalId, 1, from, contractEnd, MappingStatus.SUPERSEDED));

        MappingCoverageResult result = service.resolveMappingCoverage(
                ProviderName.KITE, "aaa10", contractEnd.plusSeconds(10), contractEnd.plusSeconds(100));

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_MAPPING);
    }

    // 11. Effective-from/effective-to boundary conditions: half-open semantics mean a query
    // interval touching exactly [effectiveFrom, effectiveTo) is fully covered, but one extending
    // one instant past effectiveTo is not.
    @Test
    void coverageHonorsHalfOpenEffectiveFromEffectiveToBoundaries() {
        Instant from = Instant.now();
        Instant to = from.plusSeconds(1000);
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa11", canonicalId, 1, from, to, MappingStatus.ACTIVE));

        assertThat(service.resolveMappingCoverage(ProviderName.KITE, "aaa11", from, to).status())
                .isEqualTo(MappingCoverageStatus.FULLY_RESOLVED);
        // One instant past effectiveTo is outside the mapping's validity window.
        assertThat(service.resolveMappingCoverage(ProviderName.KITE, "aaa11", from, to.plusSeconds(1)).status())
                .isEqualTo(MappingCoverageStatus.NO_CONTINUOUS_MAPPING);
    }

    // 12. Open-ended mapping validity intervals (effectiveTo == null) cover any requested range
    // extending arbitrarily far into the future.
    @Test
    void coverageResolvesAnOpenEndedMappingForARangeFarBeyondItsEffectiveFrom() {
        Instant from = Instant.now();
        UUID canonicalId = UUID.randomUUID();
        mappingRepo.insert(rawMapping(ProviderName.KITE, "aaa12", canonicalId, 1, from, null, MappingStatus.ACTIVE));

        MappingCoverageResult result = service.resolveMappingCoverage(
                ProviderName.KITE, "aaa12", from.plusSeconds(100), from.plusSeconds(365L * 24 * 3600));

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.FULLY_RESOLVED);
        assertThat(result.canonicalInstrumentId()).isEqualTo(canonicalId);
    }

    @Test
    void coverageIsNoMappingWhenNothingOverlapsTheRangeAtAll() {
        MappingCoverageResult result = service.resolveMappingCoverage(
                ProviderName.KITE, "aaa-missing", Instant.now(), Instant.now().plusSeconds(1000));

        assertThat(result.status()).isEqualTo(MappingCoverageStatus.NO_MAPPING);
        assertThat(result.canonicalInstrumentId()).isNull();
        assertThat(result.distinctCanonicalIds()).isEmpty();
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
