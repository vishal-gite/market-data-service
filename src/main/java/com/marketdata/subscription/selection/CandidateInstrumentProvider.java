package com.marketdata.subscription.selection;

import com.marketdata.instrument.model.DerivativeContract;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.List;

@Component
public class CandidateInstrumentProvider {

    private final InstrumentUniverseDiscovery discovery;

    public CandidateInstrumentProvider(InstrumentUniverseDiscovery discovery) {
        this.discovery = discovery;
    }

    public List<DerivativeContract> options(String underlying, LocalDate asOfDate) {
        return discovery.discoverOptions(underlying, asOfDate);
    }

    public ContractDiscoveryResult optionDiscovery(String underlying, LocalDate asOfDate) {
        return discovery.discoverOptionsDetailed(underlying, asOfDate);
    }

    public List<DerivativeContract> futures(String underlying, LocalDate asOfDate) {
        return discovery.discoverFutures(underlying, asOfDate);
    }

    public ContractDiscoveryResult futureDiscovery(String underlying, LocalDate asOfDate) {
        return discovery.discoverFuturesDetailed(underlying, asOfDate);
    }
}
