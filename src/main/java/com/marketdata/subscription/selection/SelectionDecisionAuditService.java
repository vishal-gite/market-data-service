package com.marketdata.subscription.selection;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.subscription.model.SubscriptionTarget;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.Timestamp;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class SelectionDecisionAuditService {

    private final JdbcTemplate jdbcTemplate;
    private final NamedParameterJdbcTemplate namedJdbcTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public SelectionDecisionAuditService(
            JdbcTemplate jdbcTemplate,
            NamedParameterJdbcTemplate namedJdbcTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.namedJdbcTemplate = namedJdbcTemplate;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @Transactional
    public void persist(SelectionRunResult run, Collection<SubscriptionTarget> legacyTargets) {
        Set<String> adaptive = run.targets().stream()
                .map(SubscriptionTarget::contractIdentity)
                .collect(Collectors.toCollection(TreeSet::new));
        Set<String> legacy = legacyTargets == null ? Set.of() : legacyTargets.stream()
                .map(SubscriptionTarget::contractIdentity)
                .collect(Collectors.toCollection(TreeSet::new));
        Set<String> adaptiveOnly = new TreeSet<>(adaptive);
        adaptiveOnly.removeAll(legacy);
        Set<String> legacyOnly = new TreeSet<>(legacy);
        legacyOnly.removeAll(adaptive);
        List<String> previous = previousSelectedIdentities(run.selectionMode());
        Set<String> changed = new HashSet<>(previous);
        changed.addAll(adaptive);
        Set<String> common = new HashSet<>(previous);
        common.retainAll(adaptive);
        double churn = changed.isEmpty() ? 0.0 : 1.0 - (double) common.size() / changed.size();

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("adaptiveSelectedIdentities", adaptive);
        summary.put("legacySelectedIdentities", legacy);
        summary.put("adaptiveOnly", adaptiveOnly);
        summary.put("legacyOnly", legacyOnly);
        summary.put("adaptiveCount", adaptive.size());
        summary.put("legacyCount", legacy.size());
        summary.put("modeDistribution", run.targets().stream()
                .collect(Collectors.groupingBy(target -> target.requestedMode().name(), TreeMap::new, Collectors.counting())));
        summary.put("tierDistribution", run.targets().stream()
                .collect(Collectors.groupingBy(target -> target.tier().name(), TreeMap::new, Collectors.counting())));
        summary.put("capacityRejectedCount", run.decisions().stream()
                .filter(decision -> decision.rejectionReason() != null
                        && decision.rejectionReason().startsWith("CAPACITY_EXHAUSTED"))
                .count());
        summary.put("coverageRejectedCount", run.decisions().stream()
                .filter(decision -> decision.rejectionReason() != null
                        && decision.rejectionReason().contains("REQUIRED_COVERAGE"))
                .count());
        summary.put("selectionChurn", churn);
        summary.put("previousSelectedCount", previous.size());

        String summaryJson = json(summary);
        jdbcTemplate.update("""
                INSERT INTO subscription_selection_runs (
                    run_id, selected_at, selection_mode, instrument_master_version,
                    candidate_count, selected_count, rejected_count, legacy_count,
                    legacy_only_count, adaptive_only_count, summary
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSONB))
                """,
                run.runId(), Timestamp.from(run.selectedAt()), run.selectionMode(),
                run.decisions().stream().map(SelectionDecision::instrumentMasterVersion)
                        .filter(Objects::nonNull).findFirst().orElse(null),
                run.candidateCount(), run.selectedCount(), run.rejectedCount(),
                legacy.size(), legacyOnly.size(), adaptiveOnly.size(), summaryJson);

        List<MapSqlParameterSource> batch = run.decisions().stream()
                .map(this::decisionParameters)
                .toList();
        if (!batch.isEmpty()) {
            namedJdbcTemplate.batchUpdate("""
                    INSERT INTO subscription_selection_decisions (
                        run_id, selected_at, selection_mode, contract_identity, instrument_token,
                        trading_symbol, exchange, instrument_master_version, underlying, expiry,
                        strike, option_type, instrument_type, segment, eligible, selected,
                        reason, rejection_reason, market_regime, coverage_group, ranking_score,
                        tier, subscription_mode, priority, owning_connection, observations
                    ) VALUES (
                        :runId, :selectedAt, :selectionMode, :contractIdentity, :instrumentToken,
                        :tradingSymbol, :exchange, :masterVersion, :underlying, :expiry,
                        :strike, :optionType, :instrumentType, :segment, :eligible, :selected,
                        :reason, :rejectionReason, :marketRegime, :coverageGroup, :rankingScore,
                        :tier, :subscriptionMode, :priority, :owningConnection, CAST(:observations AS JSONB)
                    )
                    """, batch.toArray(MapSqlParameterSource[]::new));
        }

        meterRegistry.counter("marketdata.subscription.selection.runs", "mode", run.selectionMode()).increment();
        meterRegistry.counter("marketdata.subscription.selection.candidates", "mode", run.selectionMode())
                .increment(run.candidateCount());
        meterRegistry.counter("marketdata.subscription.selection.selected", "mode", run.selectionMode())
                .increment(run.selectedCount());
        meterRegistry.counter("marketdata.subscription.selection.rejected", "mode", run.selectionMode())
                .increment(run.rejectedCount());
        meterRegistry.summary("marketdata.subscription.selection.churn", "mode", run.selectionMode()).record(churn);
        run.targets().forEach(target -> {
            meterRegistry.counter("marketdata.subscription.selection.selected.by_tier",
                    "tier", target.tier().name()).increment();
            meterRegistry.counter("marketdata.subscription.selection.selected.by_mode",
                    "subscription_mode", target.requestedMode().name()).increment();
        });
    }

    private List<String> previousSelectedIdentities(String mode) {
        return jdbcTemplate.queryForList("""
                SELECT decision.contract_identity
                FROM subscription_selection_decisions decision
                WHERE decision.run_id = (
                    SELECT run_id FROM subscription_selection_runs
                    WHERE selection_mode = ?
                    ORDER BY selected_at DESC
                    LIMIT 1
                )
                AND decision.selected = TRUE
                """, String.class, mode);
    }

    private MapSqlParameterSource decisionParameters(SelectionDecision decision) {
        return new MapSqlParameterSource()
                .addValue("runId", decision.runId())
                .addValue("selectedAt", Timestamp.from(decision.selectedAt()))
                .addValue("selectionMode", decision.selectionMode())
                .addValue("contractIdentity", decision.contractIdentity())
                .addValue("instrumentToken", decision.instrumentToken())
                .addValue("tradingSymbol", decision.tradingSymbol())
                .addValue("exchange", decision.exchange())
                .addValue("masterVersion", decision.instrumentMasterVersion())
                .addValue("underlying", decision.underlying())
                .addValue("expiry", decision.expiry() == null ? null : Date.valueOf(decision.expiry()))
                .addValue("strike", decision.strike())
                .addValue("optionType", "CE".equals(decision.optionType()) || "PE".equals(decision.optionType())
                        ? decision.optionType() : null)
                .addValue("instrumentType", decision.instrumentType())
                .addValue("segment", decision.segment())
                .addValue("eligible", decision.eligible())
                .addValue("selected", decision.selected())
                .addValue("reason", decision.reason())
                .addValue("rejectionReason", decision.rejectionReason())
                .addValue("marketRegime", decision.marketRegime() == null ? null : decision.marketRegime().name())
                .addValue("coverageGroup", decision.coverageGroup())
                .addValue("rankingScore", decision.rankingScore())
                .addValue("tier", decision.tier() == null ? null : decision.tier().name())
                .addValue("subscriptionMode", decision.mode() == null ? null : decision.mode().name())
                .addValue("priority", decision.priority() == null ? null : decision.priority().getWeight())
                .addValue("owningConnection", decision.owningConnection())
                .addValue("observations", json(decision.observations()));
    }

    private String json(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize subscription selection audit data", e);
        }
    }
}
