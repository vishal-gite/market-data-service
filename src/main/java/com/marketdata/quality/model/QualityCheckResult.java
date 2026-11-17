package com.marketdata.quality.model;

import java.util.Collections;
import java.util.List;

public record QualityCheckResult(
        boolean isValid,
        boolean isQuarantined,
        List<QualityViolationRecord> violations
) {
    private static final QualityCheckResult VALID_INSTANCE =
            new QualityCheckResult(true, false, Collections.emptyList());

    public static QualityCheckResult valid() {
        return VALID_INSTANCE;
    }

    public static QualityCheckResult warning(List<QualityViolationRecord> violations) {
        return new QualityCheckResult(true, false, violations);
    }

    public static QualityCheckResult quarantine(List<QualityViolationRecord> violations) {
        return new QualityCheckResult(false, true, violations);
    }
}