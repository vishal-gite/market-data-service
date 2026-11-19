package com.marketdata.historical.backfill;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.controller.dto.DiscoverBackfillRequestDto;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.controller.exception.HistoricalFeatureUnavailableException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.repository.InstrumentRepository;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Component
public class MultiInstrumentBackfillEngine {

    private final InstrumentRepository instruments;
    private final BackfillTaskCoordinator coordinator;
    private final ApplicationProperties properties;
    private final HistoricalMarketDataProvider historicalClient;

    public MultiInstrumentBackfillEngine(
            InstrumentRepository instruments,
            BackfillTaskCoordinator coordinator,
            HistoricalMarketDataProvider historicalClient,
            ApplicationProperties properties
    ) {
        this.instruments = instruments;
        this.coordinator = coordinator;
        this.historicalClient = historicalClient;
        this.properties = properties;
    }

    public List<UUID> submit(DiscoverBackfillRequestDto request) {
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            throw new HistoricalFeatureUnavailableException("Kite historical backfill is disabled or no valid Kite session is available");
        }
        if (!request.toTimestamp().isAfter(request.fromTimestamp())) {
            throw new InvalidHistoricalRequestException("toTimestamp must be after fromTimestamp");
        }
        validateSelectionEnabled(request);

        List<String> underlyings = request.underlyings().stream()
                .map(this::normalizeUnderlying)
                .distinct()
                .toList();
        if (request.includeOptions()) {
            Set<String> configured = properties.historical().options().underlyings().stream()
                    .map(this::normalizeUnderlying)
                    .collect(java.util.stream.Collectors.toSet());
            if (!configured.containsAll(underlyings)) {
                throw new InvalidHistoricalRequestException("Option backfill requested for an underlying not enabled in marketdata.historical.options.underlyings");
            }
        }
        Map<Long, InstrumentSelection> selections = new LinkedHashMap<>();

        if (request.includeUnderlying()) {
            for (String underlying : underlyings) {
                for (Instrument instrument : instruments.findKnownIndices(indexAliases(underlying))) {
                    if (instrument.instrumentToken() > 0) {
                        selections.putIfAbsent(instrument.instrumentToken(),
                                new InstrumentSelection(instrument.instrumentToken(), instrument.tradingSymbol(), false));
                    }
                }
            }
        }

        if (request.includeOptions() || request.includeFutures()) {
            Collection<DerivativeContract> contracts = instruments.findKnownDerivatives(
                    underlyings,
                    request.includeOptions(),
                    request.includeFutures(),
                    request.expiries(),
                    request.strikes()
            );
            for (DerivativeContract contract : contracts) {
                if (contract.instrumentToken() > 0 && contract.tradingSymbol() != null
                        && (!contract.isOption() || (contract.expiryDate() != null
                        && contract.strikePrice() != null && contract.optionType() != null))) {
                    selections.putIfAbsent(contract.instrumentToken(),
                            new InstrumentSelection(contract.instrumentToken(), contract.tradingSymbol(), true));
                }
            }
        }

        if (selections.isEmpty()) {
            throw new InvalidHistoricalRequestException(
                    "No instruments matched the requested selection in retained instrument-master snapshots"
            );
        }

        HistoricalInterval interval = HistoricalInterval.resolve(request.timeFrame(), properties.historical().defaultInterval());
        List<UUID> jobs = new ArrayList<>(selections.size());
        for (InstrumentSelection selection : selections.values()) {
            jobs.add(coordinator.submitJob(
                    selection.instrumentToken(),
                    selection.tradingSymbol(),
                    request.fromTimestamp(),
                    request.toTimestamp(),
                    interval,
                    selection.derivative()
            ));
        }
        return List.copyOf(jobs);
    }

    private void validateSelectionEnabled(DiscoverBackfillRequestDto request) {
        if (!request.includeUnderlying() && !request.includeOptions() && !request.includeFutures()) {
            throw new InvalidHistoricalRequestException("At least one instrument category must be selected");
        }
        if (request.includeUnderlying() && !properties.historical().underlying().enabled()) {
            throw new HistoricalFeatureUnavailableException("Underlying historical backfill is disabled");
        }
        if (request.includeOptions() && !properties.historical().options().enabled()) {
            throw new HistoricalFeatureUnavailableException("Options historical backfill is disabled");
        }
        if (request.includeFutures() && !properties.historical().futures().enabled()) {
            throw new HistoricalFeatureUnavailableException("Futures historical backfill is disabled");
        }
    }

    private String normalizeUnderlying(String underlying) {
        if (underlying == null || underlying.isBlank()) {
            throw new InvalidHistoricalRequestException("underlyings must not contain blank values");
        }
        return underlying.trim().toUpperCase(Locale.ROOT);
    }

    private Collection<String> indexAliases(String underlying) {
        return switch (underlying) {
            case "NIFTY" -> List.of("NIFTY 50", "NIFTY");
            case "BANKNIFTY" -> List.of("NIFTY BANK", "BANKNIFTY");
            case "INDIA VIX", "INDIAVIX" -> List.of("INDIA VIX", "INDIAVIX");
            default -> Set.of(underlying);
        };
    }

    private record InstrumentSelection(long instrumentToken, String tradingSymbol, boolean derivative) {}
}
