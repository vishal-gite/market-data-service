package com.marketdata.quality.model;

public record QualityViolationRecord(
        QualityViolationType violationType,
        ValidationSeverity severity,
        String ruleName,
        String description,
        String observedValue,
        String thresholdValue
) {}