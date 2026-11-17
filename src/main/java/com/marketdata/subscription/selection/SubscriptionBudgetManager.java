package com.marketdata.subscription.selection;

import com.marketdata.config.application.ApplicationProperties;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class SubscriptionBudgetManager {

    private final SelectionProperties properties;
    private final int brokerLimit;
    private final SubscriptionPriorityManager priorityManager;

    public SubscriptionBudgetManager(
            SelectionProperties properties,
            ApplicationProperties applicationProperties,
            SubscriptionPriorityManager priorityManager
    ) {
        this.properties = properties;
        this.brokerLimit = applicationProperties.provider().kite().maxTokensPerConnection()
                * applicationProperties.provider().kite().maxWebsocketConnections();
        this.priorityManager = priorityManager;
    }

    public BudgetSelection select(Collection<RankedCandidate> candidates) {
        int limit = Math.min(brokerLimit, properties.getCoverage().getMaxTotalSelected());
        List<RankedCandidate> ordered = candidates.stream()
                .sorted(priorityManager.ordering())
                .toList();
        List<RankedCandidate> selected = new ArrayList<>();
        Map<String, String> rejected = new LinkedHashMap<>();
        EnumMap<SubscriptionTier, Integer> tierCounts = new EnumMap<>(SubscriptionTier.class);
        Map<String, Integer> perUnderlyingOptions = new HashMap<>();

        for (RankedCandidate candidate : ordered) {
            String identity = candidate.target().contractIdentity();
            SubscriptionTier tier = candidate.target().tier();
            int tierLimit = tierLimit(tier);
            if (selected.size() >= limit) {
                rejected.put(identity, candidate.requiredCoverage()
                        ? "CAPACITY_EXHAUSTED_REQUIRED_COVERAGE"
                        : "CAPACITY_EXHAUSTED");
                continue;
            }
            if (tierCounts.getOrDefault(tier, 0) >= tierLimit) {
                rejected.put(identity, "TIER_BUDGET_EXHAUSTED_" + tier);
                continue;
            }
            if (isOption(candidate) && candidate.target().underlying() != null
                    && perUnderlyingOptions.getOrDefault(candidate.target().underlying(), 0)
                    >= properties.getCoverage().getMaxOptionsPerUnderlying()) {
                rejected.put(identity, "UNDERLYING_OPTION_BUDGET_EXHAUSTED");
                continue;
            }
            selected.add(candidate);
            tierCounts.merge(tier, 1, Integer::sum);
            if (isOption(candidate) && candidate.target().underlying() != null) {
                perUnderlyingOptions.merge(candidate.target().underlying(), 1, Integer::sum);
            }
        }
        return new BudgetSelection(List.copyOf(selected), Collections.unmodifiableMap(rejected));
    }

    private int tierLimit(SubscriptionTier tier) {
        return switch (tier) {
            case T0_CORE -> Math.max(properties.getBudget().getReservedCore(), 1);
            case T1_CORE_OPTIONS -> properties.getBudget().getMaxTier1();
            case T2_EXTENDED -> properties.getBudget().getMaxTier2();
            case T3_MONITORING -> properties.getBudget().getMaxTier3();
            case T4_FUTURES -> properties.getBudget().getMaxTier4();
        };
    }

    private boolean isOption(RankedCandidate candidate) {
        String type = candidate.target().instrumentType();
        return "CE".equals(type) || "PE".equals(type);
    }
}
