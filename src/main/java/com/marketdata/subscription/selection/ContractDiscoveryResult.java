package com.marketdata.subscription.selection;

import com.marketdata.instrument.model.DerivativeContract;

import java.util.List;

public record ContractDiscoveryResult(
        List<DerivativeContract> contracts,
        List<RejectedContract> rejected
) {
    public record RejectedContract(DerivativeContract contract, String reason) {}
}
