package com.marketdata.quality.validator;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.anomaly.AnomalyDetector;
import com.marketdata.quality.deduplication.TickDeduplicator;
import com.marketdata.quality.metrics.QualityMetricsRecorder;
import com.marketdata.quality.model.*;
import com.marketdata.quality.quarantine.QuarantineHandler;
import com.marketdata.quality.rule.QualityRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

@Service
public class MarketDataQualityValidatorImpl implements MarketDataQualityValidator {

    private static final Logger log = LoggerFactory.getLogger(MarketDataQualityValidatorImpl.class);

    private final List<QualityRule> rules;
    private final AnomalyDetector anomalyDetector;
    private final TickDeduplicator deduplicator;
    private final QuarantineHandler quarantineHandler;
    private final QualityMetricsRecorder metrics;

    private record Identity(long token, long exchangeToken, String exchange, String segment,
                            String symbol, InstrumentType type) {
        static Identity from(Instrument instrument, long token) {
            if (instrument == null || instrument.instrumentToken() != token || instrument.versionId() == null
                    || !instrument.isActive() || instrument.exchange().isBlank()
                    || instrument.segment() == null || instrument.segment().isBlank()
                    || instrument.tradingSymbol().isBlank()) {
                return null;
            }
            return new Identity(token, instrument.exchangeToken(),
                    instrument.exchange().trim().toUpperCase(Locale.ROOT),
                    instrument.segment().trim().toUpperCase(Locale.ROOT),
                    instrument.tradingSymbol().trim().toUpperCase(Locale.ROOT), instrument.instrumentType());
        }
    }

    private record AcceptedState(TickSanityState tick, Identity identity, UUID masterVersion) {}
    private final ConcurrentHashMap<Long, AcceptedState> tokenStates = new ConcurrentHashMap<>(4096);
    private final Object[] tokenLocks = new Object[1024];
    private final Semaphore admission;

    @Autowired
    public MarketDataQualityValidatorImpl(
            List<QualityRule> rules,
            AnomalyDetector anomalyDetector,
            TickDeduplicator deduplicator,
            QuarantineHandler quarantineHandler,
            QualityMetricsRecorder metrics,
            @Value("${marketdata.quality.max-tracked-instruments:262144}") int maxTrackedInstruments
    ) {
        if (maxTrackedInstruments <= 0) {
            throw new IllegalArgumentException("marketdata.quality.max-tracked-instruments must be positive");
        }
        // Sort rules by priority order at boot time
        this.rules = rules.stream()
                .sorted(Comparator.comparingInt(QualityRule::getOrder))
                .toList();
        this.anomalyDetector = anomalyDetector;
        this.deduplicator = deduplicator;
        this.quarantineHandler = quarantineHandler;
        this.metrics = metrics;
        this.admission = new Semaphore(maxTrackedInstruments);
        Arrays.setAll(tokenLocks, ignored -> new Object());
        log.info("Initialized MarketDataQualityValidator with {} prioritized quality rules", this.rules.size());
    }

    public MarketDataQualityValidatorImpl(List<QualityRule> rules, AnomalyDetector anomalyDetector,
                                          TickDeduplicator deduplicator, QuarantineHandler quarantineHandler,
                                          QualityMetricsRecorder metrics) {
        this(rules, anomalyDetector, deduplicator, quarantineHandler, metrics, 262144);
    }

    @Override
    public QualityCheckResult validate(NormalizedTick tick, String pipelineSource) {
        return validate(tick, pipelineSource, null);
    }

    @Override
    public QualityCheckResult validate(NormalizedTick tick, String pipelineSource, Instrument instrument) {
        long startNanos = System.nanoTime();

        try {
            synchronized (tokenLocks[(Long.hashCode(tick.instrumentToken()) & Integer.MAX_VALUE) % tokenLocks.length]) {
                Identity identity = Identity.from(instrument, tick.instrumentToken());
                if (identity == null) {
                    return reject(tick, pipelineSource, QualityViolationType.INSTRUMENT_IDENTITY_UNAVAILABLE,
                            "Missing, inactive or ambiguous instrument identity or master version");
                }
                AcceptedState previous = tokenStates.get(tick.instrumentToken());
                if (previous != null && !previous.identity().equals(identity)) {
                    return reject(tick, pipelineSource, QualityViolationType.INSTRUMENT_IDENTITY_CHANGED,
                            "Instrument identity differs from the accepted token binding");
                }
                boolean reserved = previous == null;
                if (reserved && !admission.tryAcquire()) {
                    return reject(tick, pipelineSource, QualityViolationType.QUALITY_STATE_CAPACITY_EXCEEDED,
                            "Quality state capacity reached; existing baselines retained");
                }
                try {
                    return validateLocked(tick, pipelineSource, identity, instrument.versionId(), previous);
                } finally {
                    if (reserved && !tokenStates.containsKey(tick.instrumentToken())) {
                        admission.release();
                    }
                }
            }
        } finally {
            metrics.recordValidationExecutionNanos(System.nanoTime() - startNanos);
        }
    }

    private QualityCheckResult reject(NormalizedTick tick, String source, QualityViolationType type, String message) {
        QualityViolationRecord violation = new QualityViolationRecord(type, ValidationSeverity.CRITICAL,
                "IDENTITY_OR_CAPACITY", message, "REJECTED", "VERIFIED_IDENTITY_AND_CAPACITY");
        metrics.recordViolation(type);
        metrics.recordTickQuarantined();
        List<QualityViolationRecord> violations = List.of(violation);
        quarantineHandler.handleQuarantine(tick, violations, source);
        return QualityCheckResult.quarantine(violations);
    }

    private QualityCheckResult validateLocked(NormalizedTick tick, String pipelineSource, Identity identity,
                                               UUID masterVersion, AcceptedState previous) {
        if (deduplicator.isDuplicate(tick)) {
            metrics.recordDuplicateDropped();
            return QualityCheckResult.quarantine(List.of(new QualityViolationRecord(
                    QualityViolationType.DUPLICATE_TICK_PAYLOAD, ValidationSeverity.INFO, "DEDUPLICATOR",
                    "Identical payload retransmitted by broker", "DUPLICATE", "UNIQUE")));
        }

        TickSanityState prevState = previous != null ? previous.tick() : null;
        if (isOutOfOrder(tick, prevState)) {
            QualityViolationRecord violation = new QualityViolationRecord(
                    QualityViolationType.OUT_OF_ORDER_TICK, ValidationSeverity.CRITICAL,
                    "ORDERING_RULE", "Tick precedes the last accepted comparable timestamp",
                    "exchange=" + tick.exchangeTimestamp() + ", ingress=" + tick.systemIngressTimestamp(),
                    "exchange=" + prevState.lastReliableExchangeTimestamp()
                            + ", ingress=" + prevState.lastIngressTimestamp());
            metrics.recordViolation(violation.violationType());
            metrics.recordTickQuarantined();
            List<QualityViolationRecord> violations = List.of(violation);
            quarantineHandler.handleQuarantine(tick, violations, pipelineSource);
            return QualityCheckResult.quarantine(violations);
        }
        List<QualityViolationRecord> violations = new ArrayList<>();
        boolean isCritical = false;

        for (QualityRule rule : rules) {
            Optional<QualityViolationRecord> violationOpt = rule.evaluate(tick, prevState);
            if (violationOpt.isPresent()) {
                QualityViolationRecord violation = violationOpt.get();
                violations.add(violation);
                metrics.recordViolation(violation.violationType());
                if (violation.severity() == ValidationSeverity.CRITICAL) {
                    isCritical = true;
                    break;
                }
            }
        }
        if (!isCritical) {
            Optional<QualityViolationRecord> spikeOpt = anomalyDetector.detectSpike(tick, prevState);
            if (spikeOpt.isPresent()) {
                QualityViolationRecord spikeViolation = spikeOpt.get();
                violations.add(spikeViolation);
                metrics.recordViolation(spikeViolation.violationType());
                if (spikeViolation.severity() == ValidationSeverity.CRITICAL) {
                    isCritical = true;
                }
            }
        }
        if (isCritical) {
            metrics.recordTickQuarantined();
            quarantineHandler.handleQuarantine(tick, violations, pipelineSource);
            return QualityCheckResult.quarantine(violations);
        }
        updateState(tick, prevState, identity, masterVersion);
        deduplicator.recordAccepted(tick);
        metrics.recordTickPassed();
        return violations.isEmpty() ? QualityCheckResult.valid() : QualityCheckResult.warning(violations);
    }

    private boolean isOutOfOrder(NormalizedTick tick, TickSanityState previous) {
        if (previous == null) {
            return false;
        }
        if (previous.lastIngressTimestamp() != null
                && tick.systemIngressTimestamp().isBefore(previous.lastIngressTimestamp())) {
            return true;
        }
        return tick.timestampSource() == TimestampSource.EXCHANGE_WIRE
                && tick.exchangeTimestamp() != null
                && previous.lastReliableExchangeTimestamp() != null
                && tick.exchangeTimestamp().isBefore(previous.lastReliableExchangeTimestamp());
    }

    private void updateState(NormalizedTick tick, TickSanityState prevState, Identity identity, UUID masterVersion) {
        long totalVolume = tick.totalVolume() != null
                ? tick.totalVolume()
                : prevState != null ? prevState.totalVolume() : 0L;
        long openInterest = tick.openInterest() != null
                ? tick.openInterest()
                : prevState != null ? prevState.openInterest() : 0L;
        if (prevState == null) {
            tokenStates.put(tick.instrumentToken(), new AcceptedState(TickSanityState.initial(tick.instrumentToken())
                    .next(tick.lastPrice(), totalVolume, openInterest, tick.exchangeTimestamp(),
                            tick.systemIngressTimestamp(), tick.timestampSource()), identity, masterVersion));
        } else {
            tokenStates.put(tick.instrumentToken(), new AcceptedState(prevState.next(
                    tick.lastPrice(), totalVolume, openInterest, tick.exchangeTimestamp(),
                    tick.systemIngressTimestamp(), tick.timestampSource()
            ), identity, masterVersion));
        }
    }
}