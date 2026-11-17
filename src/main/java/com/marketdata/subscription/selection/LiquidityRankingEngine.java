package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.function.Function;

@Component
public class LiquidityRankingEngine {

    private static final Duration MAX_OBSERVATION_AGE = Duration.ofMinutes(2);
    private final MarketObservationProvider observations;
    private final InstrumentDataQualityEvaluator qualityEvaluator;
    private final SelectionProperties properties;

    public LiquidityRankingEngine(
            MarketObservationProvider observations,
            InstrumentDataQualityEvaluator qualityEvaluator,
            SelectionProperties properties
    ) {
        this.observations = observations;
        this.qualityEvaluator = qualityEvaluator;
        this.properties = properties;
    }

    public List<RankedCandidate> rank(
            Collection<SubscriptionTarget> targets,
            Set<String> requiredCoverage,
            Instant now
    ) {
        Map<String, List<SubscriptionTarget>> groups = new TreeMap<>();
        for (SubscriptionTarget target : targets) {
            groups.computeIfAbsent(coverageGroup(target), ignored -> new ArrayList<>()).add(target);
        }
        List<RankedCandidate> ranked = new ArrayList<>();
        SelectionProperties.Ranking ranking = properties.getRanking();
        Duration maxAge = ranking.getObservationMaxAge() == null
                ? MAX_OBSERVATION_AGE
                : ranking.getObservationMaxAge();
        for (Map.Entry<String, List<SubscriptionTarget>> group : groups.entrySet()) {
            List<SubscriptionTarget> members = group.getValue().stream()
                    .sorted(Comparator.comparing(SubscriptionTarget::contractIdentity))
                    .toList();
            Map<Long, LiquidityObservation> groupObservations = new HashMap<>();
            Map<Long, InstrumentDataQualityEvaluator.Evaluation> qualities = new HashMap<>();
            Set<Long> freshTokens = new HashSet<>();
            for (SubscriptionTarget target : members) {
                LiquidityObservation observation = observations.latest(target.instrumentToken()).orElse(null);
                groupObservations.put(target.instrumentToken(), observation);
                InstrumentDataQualityEvaluator.Evaluation quality =
                        qualityEvaluator.evaluate(observation, now, maxAge);
                qualities.put(target.instrumentToken(), quality);
                if (quality.fresh()) freshTokens.add(target.instrumentToken());
            }
            for (SubscriptionTarget target : members) {
                LiquidityObservation observation = groupObservations.get(target.instrumentToken());
                InstrumentDataQualityEvaluator.Evaluation quality = qualities.get(target.instrumentToken());
                double score = observationScore(target, members, groupObservations, freshTokens, quality.fresh(), ranking);
                boolean coverage = requiredCoverage.contains(target.contractIdentity());
                ranked.add(new RankedCandidate(target, group.getKey(), coverage, score,
                        reason(observation, quality, score), observation));
            }
        }
        ranked.sort(Comparator
                .comparing(RankedCandidate::requiredCoverage).reversed()
                .thenComparing(Comparator.comparingDouble(RankedCandidate::score).reversed())
                .thenComparing(candidate -> candidate.target().contractIdentity()));
        return List.copyOf(ranked);
    }

    private double observationScore(
            SubscriptionTarget target,
            List<SubscriptionTarget> peers,
            Map<Long, LiquidityObservation> data,
            Set<Long> freshTokens,
            boolean fresh,
            SelectionProperties.Ranking ranking
    ) {
        LiquidityObservation observation = data.get(target.instrumentToken());
        if (observation == null || !fresh) return 0.0;
        FeatureScore volume = rankedFeature(peers, data, freshTokens, target, ranking.getVolumeWeight(),
                LiquidityObservation::volume);
        FeatureScore oi = rankedFeature(peers, data, freshTokens, target, ranking.getOpenInterestWeight(),
                LiquidityObservation::openInterest);
        FeatureScore spreadScore = rankedFeature(peers, data, freshTokens, target, ranking.getSpreadWeight(), value -> {
                    BigDecimal spreadValue = value.spread();
                    return spreadValue == null || spreadValue.signum() < 0 ? null : 1_000_000_000L - Math.min(1_000_000_000L, spreadValue.movePointRight(4).longValue());
                });
        FeatureScore depth = rankedFeature(peers, data, freshTokens, target, ranking.getDepthWeight(),
                value -> value.hasDepth()
                        ? value.bestBidQuantity() + value.bestAskQuantity()
                        : null);
        double totalWeight = volume.weight() + oi.weight() + spreadScore.weight() + depth.weight();
        return totalWeight == 0 ? 0
                : (volume.score() + oi.score() + spreadScore.score() + depth.score()) / totalWeight;
    }

    private FeatureScore rankedFeature(
            List<SubscriptionTarget> peers,
            Map<Long, LiquidityObservation> data,
            Set<Long> freshTokens,
            SubscriptionTarget target,
            double weight,
            Function<LiquidityObservation, Long> feature
    ) {
        if (weight <= 0) return new FeatureScore(0, 0);
        LiquidityObservation current = data.get(target.instrumentToken());
        Long currentValue = current == null ? null : feature.apply(current);
        if (currentValue == null) return new FeatureScore(0, 0);
        List<Long> peerValues = peers.stream()
                .filter(peer -> freshTokens.contains(peer.instrumentToken()))
                .map(peer -> data.get(peer.instrumentToken()))
                .filter(Objects::nonNull)
                .map(feature)
                .filter(Objects::nonNull)
                .sorted()
                .toList();
        if (peerValues.isEmpty()) return new FeatureScore(0, 0);
        double percentile = percentile(peerValues, currentValue);
        return new FeatureScore(percentile * weight, weight);
    }

    private record FeatureScore(double score, double weight) {}

    private double percentile(List<Long> sorted, long value) {
        if (sorted.size() == 1) return 1.0;
        int lower = 0;
        int equal = 0;
        for (Long candidate : sorted) {
            if (candidate < value) lower++;
            else if (candidate == value) equal++;
        }
        return (lower + Math.max(0, equal - 1) * 0.5) / (sorted.size() - 1.0);
    }

    private String reason(
            LiquidityObservation observation,
            InstrumentDataQualityEvaluator.Evaluation quality,
            double score
    ) {
        if (observation == null) return "COVERAGE_FIRST_NO_LIVE_LIQUIDITY_OBSERVATION";
        if (!quality.fresh()) return "COVERAGE_FIRST_" + quality.reason();
        return "FRESH_GROUP_NORMALIZED_LIQUIDITY_SCORE_" + String.format(Locale.ROOT, "%.3f", score);
    }

    private String coverageGroup(SubscriptionTarget target) {
        return String.join("|",
                Objects.toString(target.underlying(), ""),
                Objects.toString(target.expiry(), ""),
                Objects.toString(target.instrumentType(), ""));
    }
}
