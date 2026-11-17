package com.marketdata.persistence.batch;

import com.marketdata.common.models.NormalizedTick;

import java.io.Serializable;

public record NormalizedTickEnvelope(
        NormalizedTick tick,
        long ingressNanos
) implements Serializable {
    private static final long serialVersionUID = 1L;
}