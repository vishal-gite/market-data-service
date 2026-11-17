package com.marketdata.quality.model;

public enum ValidationSeverity {
    INFO,       // Minor observation (e.g., zero volume on illiquid far OTM strike)
    WARNING,    // Potential latency delay or unusual velocity (tick allowed with audit flag)
    CRITICAL    // Corrupt tick (Negative price, crossed spread, negative volume) -> Hard drop to DLQ
}