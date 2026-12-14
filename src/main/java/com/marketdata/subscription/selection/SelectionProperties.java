package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionMode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "marketdata.subscription.selection")
public class SelectionProperties {

    @NotNull
    private SelectionMode mode = SelectionMode.LEGACY;
    @Valid
    @NotNull
    private final Universe universe = new Universe();
    @Valid
    @NotNull
    private final Expiry expiry = new Expiry();
    @Valid
    @NotNull
    private final Strike strike = new Strike();
    @Valid
    @NotNull
    private final Coverage coverage = new Coverage();
    @Valid
    @NotNull
    private final Budget budget = new Budget();
    @Valid
    @NotNull
    private final Regime regime = new Regime();
    @Valid
    @NotNull
    private final AntiChurn antiChurn = new AntiChurn();
    @Valid
    @NotNull
    private final Modes modes = new Modes();
    @Valid
    @NotNull
    private final Ranking ranking = new Ranking();

    public SelectionMode getMode() { return mode; }
    public void setMode(SelectionMode mode) { this.mode = mode; }
    public Universe getUniverse() { return universe; }
    public Expiry getExpiry() { return expiry; }
    public Strike getStrike() { return strike; }
    public Coverage getCoverage() { return coverage; }
    public Budget getBudget() { return budget; }
    public Regime getRegime() { return regime; }
    public AntiChurn getAntiChurn() { return antiChurn; }
    public Modes getModes() { return modes; }
    public Ranking getRanking() { return ranking; }

    @AssertTrue(message = "Selection thresholds are inconsistent")
    public boolean isPolicyConfigurationValid() {
        return universe.getUnderlyings() != null && universe.getUnderlyings().stream()
                .allMatch(underlying -> underlying != null && universe.spotSymbol(underlying) != null)
                && (!universe.isRestrictLive() || mode == SelectionMode.ADAPTIVE && universe.isRestrictedConfigurationValid())
                && (universe.getDeploymentPolicy() != DeploymentPolicy.SINGLE_UNDERLYING
                        || universe.isRestrictLive() && universe.getUnderlyings().size() == 1
                        && modes.getCore() == SubscriptionMode.FULL && modes.getCoreOptions() == SubscriptionMode.FULL
                        && modes.getExtended() == SubscriptionMode.FULL && modes.getFutures() == SubscriptionMode.FULL)
                && regime.getLowVixUpper() < regime.getHighVixLower()
                && antiChurn.getPromotionScoreThreshold() > antiChurn.getDemotionScoreThreshold()
                && antiChurn.getCooldown() != null && !antiChurn.getCooldown().isNegative()
                && antiChurn.getMinimumDwell() != null && !antiChurn.getMinimumDwell().isNegative()
                && regime.getMaxContextAge() != null && !regime.getMaxContextAge().isNegative()
                && ranking.getObservationMaxAge() != null && !ranking.getObservationMaxAge().isNegative();
    }

    public enum DeploymentPolicy { GENERIC, SINGLE_UNDERLYING }

    public static class Universe {
        @NotNull
        private DeploymentPolicy deploymentPolicy = DeploymentPolicy.GENERIC;

        public DeploymentPolicy getDeploymentPolicy() { return deploymentPolicy; }
        public void setDeploymentPolicy(DeploymentPolicy policy) { deploymentPolicy = policy; }
        private List<String> underlyings = new ArrayList<>(List.of("NIFTY", "BANKNIFTY"));
        private List<String> benchmarkSymbols = new ArrayList<>(List.of("NIFTY 50", "NIFTY BANK", "INDIA VIX"));
        private Map<String, String> spotSymbols = new LinkedHashMap<>(Map.of(
                "NIFTY", "NIFTY 50", "BANKNIFTY", "NIFTY BANK"));
        private boolean includeNiftyFinService;
        private boolean includeFutures = true;
        private boolean restrictLive;

        public boolean isRestrictLive() { return restrictLive; }
        public void setRestrictLive(boolean value) { restrictLive = value; }

        private boolean isRestrictedConfigurationValid() {
            if (underlyings.isEmpty() || benchmarkSymbols == null || includeNiftyFinService
                    || benchmarkSymbols.stream().anyMatch(symbol -> symbol == null || symbol.isBlank())) return false;
            var enabled = underlyings.stream().map(name -> name.trim().toUpperCase(Locale.ROOT)).toList();
            return enabled.stream().distinct().count() == enabled.size()
                    && spotSymbols.entrySet().stream().noneMatch(entry -> !enabled.contains(entry.getKey())
                            && effectiveBenchmarkSymbols().contains(entry.getValue().trim().toUpperCase(Locale.ROOT)));
        }
        public List<String> getUnderlyings() { return underlyings; }
        public void setUnderlyings(List<String> value) { underlyings = value; }
        public Map<String, String> getSpotSymbols() { return spotSymbols; }
        public void setSpotSymbols(Map<String, String> value) {
            Map<String, String> normalized = new LinkedHashMap<>();
            value.forEach((underlying, symbol) -> {
                String key = underlying.trim().toUpperCase(Locale.ROOT);
                if (key.isBlank() || symbol.isBlank() || normalized.putIfAbsent(key, symbol.trim()) != null) {
                    throw new IllegalArgumentException("Invalid underlying spot symbol mapping");
                }
            });
            spotSymbols = normalized;
        }
        public String spotSymbol(String underlying) {
            return spotSymbols.get(underlying.trim().toUpperCase(Locale.ROOT));
        }
        public List<String> effectiveBenchmarkSymbols() {
            var symbols = new LinkedHashSet<String>();
            for (String symbol : benchmarkSymbols) symbols.add(symbol.trim().toUpperCase(Locale.ROOT));
            for (String underlying : underlyings) {
                String spot = spotSymbol(underlying);
                if (spot != null) symbols.add(spot.toUpperCase(Locale.ROOT));
            }
            if (includeNiftyFinService) symbols.add("NIFTY FIN SERVICE");
            return List.copyOf(symbols);
        }
        public List<String> getBenchmarkSymbols() { return benchmarkSymbols; }
        public void setBenchmarkSymbols(List<String> value) { benchmarkSymbols = value; }
        public boolean isIncludeNiftyFinService() { return includeNiftyFinService; }
        public void setIncludeNiftyFinService(boolean value) { includeNiftyFinService = value; }
        public boolean isIncludeFutures() { return includeFutures; }
        public void setIncludeFutures(boolean value) { includeFutures = value; }
    }

    public static class Expiry {
        private boolean includeNearest = true;
        private boolean includeNext = true;
        private boolean includeMonthly = true;
        @Min(1)
        private int maxOptionExpiries = 3;
        @Min(1)
        private int maxFutureExpiries = 2;
        public boolean isIncludeNearest() { return includeNearest; }
        public void setIncludeNearest(boolean value) { includeNearest = value; }
        public boolean isIncludeNext() { return includeNext; }
        public void setIncludeNext(boolean value) { includeNext = value; }
        public boolean isIncludeMonthly() { return includeMonthly; }
        public void setIncludeMonthly(boolean value) { includeMonthly = value; }
        public int getMaxOptionExpiries() { return maxOptionExpiries; }
        public void setMaxOptionExpiries(int value) { maxOptionExpiries = value; }
        public int getMaxFutureExpiries() { return maxFutureExpiries; }
        public void setMaxFutureExpiries(int value) { maxFutureExpiries = value; }
    }

    public static class Strike {
        private StrikePolicy policy = StrikePolicy.HYBRID;
        @Min(0)
        private int baselineWings = 10;
        @Min(0)
        private int coverageWings = 2;
        @DecimalMin("0.001")
        @DecimalMax("1.0")
        private double spotRelativeFraction = 0.03;
        @DecimalMin("0.1")
        private double expectedMoveMultiplier = 1.5;
        @Min(1)
        private int expectedMoveHorizonMinutes = 30;
        public StrikePolicy getPolicy() { return policy; }
        public void setPolicy(StrikePolicy value) { policy = value; }
        public int getBaselineWings() { return baselineWings; }
        public void setBaselineWings(int value) { baselineWings = value; }
        public int getCoverageWings() { return coverageWings; }
        public void setCoverageWings(int value) { coverageWings = value; }
        public double getSpotRelativeFraction() { return spotRelativeFraction; }
        public void setSpotRelativeFraction(double value) { spotRelativeFraction = value; }
        public double getExpectedMoveMultiplier() { return expectedMoveMultiplier; }
        public void setExpectedMoveMultiplier(double value) { expectedMoveMultiplier = value; }
        public int getExpectedMoveHorizonMinutes() { return expectedMoveHorizonMinutes; }
        public void setExpectedMoveHorizonMinutes(int value) { expectedMoveHorizonMinutes = value; }
    }

    public static class Coverage {
        @Min(1)
        private int maxOptionsPerUnderlying = 48;
        @Min(1)
        private int maxTotalSelected = 150;
        public int getMaxOptionsPerUnderlying() { return maxOptionsPerUnderlying; }
        public void setMaxOptionsPerUnderlying(int value) { maxOptionsPerUnderlying = value; }
        public int getMaxTotalSelected() { return maxTotalSelected; }
        public void setMaxTotalSelected(int value) { maxTotalSelected = value; }
    }

    public static class Budget {
        @Min(1)
        private int reservedCore = 8;
        @Min(0)
        private int maxTier1 = 80;
        @Min(0)
        private int maxTier2 = 50;
        @Min(0)
        private int maxTier3 = 30;
        @Min(1)
        private int maxTier4 = 20;
        public int getReservedCore() { return reservedCore; }
        public void setReservedCore(int value) { reservedCore = value; }
        public int getMaxTier1() { return maxTier1; }
        public void setMaxTier1(int value) { maxTier1 = value; }
        public int getMaxTier2() { return maxTier2; }
        public void setMaxTier2(int value) { maxTier2 = value; }
        public int getMaxTier3() { return maxTier3; }
        public void setMaxTier3(int value) { maxTier3 = value; }
        public int getMaxTier4() { return maxTier4; }
        public void setMaxTier4(int value) { maxTier4 = value; }
    }

    public static class Regime {
        @DecimalMin("0.0")
        private double lowVixUpper = 15.0;
        @DecimalMin("0.0")
        private double highVixLower = 25.0;
        @DecimalMin("0.0")
        private double hysteresis = 1.0;
        @DecimalMin("0.0")
        private double lowVolatilityWingMultiplier = 0.75;
        @DecimalMin("0.0")
        private double normalVolatilityWingMultiplier = 1.0;
        @DecimalMin("0.0")
        private double highVolatilityWingMultiplier = 1.5;
        @NotNull
        private Duration maxContextAge = Duration.ofMinutes(5);
        public double getLowVixUpper() { return lowVixUpper; }
        public void setLowVixUpper(double value) { lowVixUpper = value; }
        public double getHighVixLower() { return highVixLower; }
        public void setHighVixLower(double value) { highVixLower = value; }
        public double getHysteresis() { return hysteresis; }
        public void setHysteresis(double value) { hysteresis = value; }
        public double getLowVolatilityWingMultiplier() { return lowVolatilityWingMultiplier; }
        public void setLowVolatilityWingMultiplier(double value) { lowVolatilityWingMultiplier = value; }
        public double getNormalVolatilityWingMultiplier() { return normalVolatilityWingMultiplier; }
        public void setNormalVolatilityWingMultiplier(double value) { normalVolatilityWingMultiplier = value; }
        public double getHighVolatilityWingMultiplier() { return highVolatilityWingMultiplier; }
        public void setHighVolatilityWingMultiplier(double value) { highVolatilityWingMultiplier = value; }
        public Duration getMaxContextAge() { return maxContextAge; }
        public void setMaxContextAge(Duration value) { maxContextAge = value; }
    }

    public static class AntiChurn {
        @NotNull
        private Duration cooldown = Duration.ofMinutes(2);
        @NotNull
        private Duration minimumDwell = Duration.ofMinutes(5);
        @Min(1)
        private int repeatedObservations = 2;
        @DecimalMin("0.0")
        @DecimalMax("1.0")
        private double promotionScoreThreshold = 0.75;
        @DecimalMin("0.0")
        @DecimalMax("1.0")
        private double demotionScoreThreshold = 0.45;
        public Duration getCooldown() { return cooldown; }
        public void setCooldown(Duration value) { cooldown = value; }
        public Duration getMinimumDwell() { return minimumDwell; }
        public void setMinimumDwell(Duration value) { minimumDwell = value; }
        public int getRepeatedObservations() { return repeatedObservations; }
        public void setRepeatedObservations(int value) { repeatedObservations = value; }
        public double getPromotionScoreThreshold() { return promotionScoreThreshold; }
        public void setPromotionScoreThreshold(double value) { promotionScoreThreshold = value; }
        public double getDemotionScoreThreshold() { return demotionScoreThreshold; }
        public void setDemotionScoreThreshold(double value) { demotionScoreThreshold = value; }
    }

    public static class Modes {
        @NotNull
        private SubscriptionMode core = SubscriptionMode.QUOTE;
        @NotNull
        private SubscriptionMode coreOptions = SubscriptionMode.FULL;
        @NotNull
        private SubscriptionMode extended = SubscriptionMode.QUOTE;
        @NotNull
        private SubscriptionMode monitoring = SubscriptionMode.LTP;
        @NotNull
        private SubscriptionMode futures = SubscriptionMode.FULL;
        public SubscriptionMode getCore() { return core; }
        public void setCore(SubscriptionMode value) { core = value; }
        public SubscriptionMode getCoreOptions() { return coreOptions; }
        public void setCoreOptions(SubscriptionMode value) { coreOptions = value; }
        public SubscriptionMode getExtended() { return extended; }
        public void setExtended(SubscriptionMode value) { extended = value; }
        public SubscriptionMode getMonitoring() { return monitoring; }
        public void setMonitoring(SubscriptionMode value) { monitoring = value; }
        public SubscriptionMode getFutures() { return futures; }
        public void setFutures(SubscriptionMode value) { futures = value; }
    }

    public static class Ranking {
        @NotNull
        private Duration observationMaxAge = Duration.ofMinutes(2);
        @DecimalMin("0.0")
        private double volumeWeight = 1.0;
        @DecimalMin("0.0")
        private double openInterestWeight = 1.0;
        @DecimalMin("0.0")
        private double spreadWeight = 1.0;
        @DecimalMin("0.0")
        private double depthWeight = 1.0;
        public Duration getObservationMaxAge() { return observationMaxAge; }
        public void setObservationMaxAge(Duration value) { observationMaxAge = value; }
        public double getVolumeWeight() { return volumeWeight; }
        public void setVolumeWeight(double value) { volumeWeight = value; }
        public double getOpenInterestWeight() { return openInterestWeight; }
        public void setOpenInterestWeight(double value) { openInterestWeight = value; }
        public double getSpreadWeight() { return spreadWeight; }
        public void setSpreadWeight(double value) { spreadWeight = value; }
        public double getDepthWeight() { return depthWeight; }
        public void setDepthWeight(double value) { depthWeight = value; }
    }
}
