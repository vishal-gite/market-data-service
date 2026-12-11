package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Recorded specification evidence. The sync observation clock does not attest consumer visibility. */
@RestController
@RequestMapping("/api/v1/reference-data/contract-specs")
public class InstrumentContractSpecController {
    private final InstrumentContractSpecHistoryRepository history;

    public InstrumentContractSpecController(InstrumentContractSpecHistoryRepository history) {
        this.history = history;
    }

    @GetMapping("/{canonicalId}")
    public ResponseEntity<ObservedSpecification> findObserved(
            @PathVariable UUID canonicalId, @RequestParam ProviderName provider, @RequestParam Instant observedAsOf) {
        return ResponseEntity.of(history.resolveAsOf(canonicalId, provider, observedAsOf).map(ObservedSpecification::from));
    }

    public record ObservedBatch(List<UUID> canonicalInstrumentIds, ProviderName provider, Instant observedAsOf) {}

    @PostMapping("/observed-batch")
    public ResponseEntity<List<ObservedSpecification>> findObservedBatch(@RequestBody ObservedBatch request) {
        var ids = request.canonicalInstrumentIds();
        if (ids == null || ids.isEmpty() || ids.size() > 128 || ids.stream().anyMatch(java.util.Objects::isNull)
                || ids.stream().distinct().count() != ids.size() || request.provider() == null || request.observedAsOf() == null) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok(history.resolveObservedBatch(ids, request.provider(), request.observedAsOf()).stream()
                .map(ObservedSpecification::from).toList());
    }

    public record ObservedSpecification(UUID canonicalInstrumentId, ProviderName provider, String providerInstrumentId,
                                        Integer lotSize, BigDecimal tickSize, BigDecimal contractMultiplier,
                                        ContractTradingStatus tradingStatus, String currency, Instant effectiveFrom,
                                        Instant sourceObservedAt, Instant sourcePublicationAt, String sourceLineage,
                                        int recordVersion) {
        static ObservedSpecification from(InstrumentContractSpecVersion version) {
            return new ObservedSpecification(version.canonicalInstrumentId(), version.provider(), version.providerInstrumentId(),
                    version.lotSize(), version.tickSize(), version.contractMultiplier(), version.tradingStatus(),
                    version.currency(), version.effectiveFrom(), version.sourceObservedAt(), version.sourcePublicationAt(),
                    version.sourceLineage(), version.recordVersion());
        }
    }
}
