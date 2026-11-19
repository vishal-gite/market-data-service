package com.marketdata.instrument.canonical;

import java.util.List;

/** Outcome of structurally validating a {@link CanonicalInstrumentAttributes} payload. */
public record MappingValidationResult(ValidationStatus status, List<String> violations) {

    public static MappingValidationResult valid() {
        return new MappingValidationResult(ValidationStatus.VALID, List.of());
    }

    public static MappingValidationResult invalid(List<String> violations) {
        return new MappingValidationResult(ValidationStatus.INVALID, List.copyOf(violations));
    }

    public boolean isValid() {
        return status == ValidationStatus.VALID;
    }
}
