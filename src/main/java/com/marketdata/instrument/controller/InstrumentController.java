package com.marketdata.instrument.controller;

import com.marketdata.instrument.controller.dto.InstrumentLookupResponseDto;
import com.marketdata.instrument.controller.dto.MasterSyncResponseDto;
import com.marketdata.instrument.controller.exception.InstrumentNotFoundException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.service.InstrumentMasterService;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/instruments")
public class InstrumentController {

    private final InstrumentMasterService masterService;
    private final InstrumentResolver resolver;

    public InstrumentController(InstrumentMasterService masterService, InstrumentResolver resolver) {
        this.masterService = masterService;
        this.resolver = resolver;
    }

    @PostMapping("/master/sync")
    public ResponseEntity<MasterSyncResponseDto> triggerManualSync() {
        MasterVersionRecord record = masterService.syncMasterDaily();
        return ResponseEntity.accepted().body(new MasterSyncResponseDto(
                record.versionId(),
                record.versionNumber(),
                record.status(),
                record.totalRecords(),
                record.derivativeCount(),
                record.activatedAt()
        ));
    }

    @GetMapping("/master/active")
    public ResponseEntity<MasterSyncResponseDto> getActiveMaster() {
        MasterVersionRecord record = masterService.getCurrentActiveVersion()
                .orElseThrow(() -> new InstrumentNotFoundException("No active master version registered"));

        return ResponseEntity.ok(new MasterSyncResponseDto(
                record.versionId(),
                record.versionNumber(),
                record.status(),
                record.totalRecords(),
                record.derivativeCount(),
                record.activatedAt()
        ));
    }

    @GetMapping("/token/{instrumentToken}")
    public ResponseEntity<InstrumentLookupResponseDto> lookupByToken(@PathVariable long instrumentToken) {
        Instrument inst = resolver.resolveByToken(instrumentToken)
                .orElseThrow(() -> new InstrumentNotFoundException("Instrument token not found: " + instrumentToken));

        return ResponseEntity.ok(new InstrumentLookupResponseDto(
                inst.instrumentToken(),
                inst.exchangeToken(),
                inst.tradingSymbol(),
                inst.name(),
                inst.tickSize(),
                inst.lotSize(),
                inst.instrumentType(),
                inst.exchange(),
                inst.segment()
        ));
    }

    @GetMapping("/symbol/{tradingSymbol}")
    public ResponseEntity<InstrumentLookupResponseDto> lookupBySymbol(@PathVariable String tradingSymbol) {
        Instrument inst = resolver.resolveBySymbol(tradingSymbol)
                .orElseThrow(() -> new InstrumentNotFoundException("Symbol not found: " + tradingSymbol));

        return ResponseEntity.ok(new InstrumentLookupResponseDto(
                inst.instrumentToken(),
                inst.exchangeToken(),
                inst.tradingSymbol(),
                inst.name(),
                inst.tickSize(),
                inst.lotSize(),
                inst.instrumentType(),
                inst.exchange(),
                inst.segment()
        ));
    }

    @GetMapping("/derivatives/chain")
    public ResponseEntity<List<DerivativeContract>> getOptionChain(
            @RequestParam String underlying,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate expiry
    ) {
        List<DerivativeContract> chain = resolver.getActiveOptionChain(underlying, expiry);
        return ResponseEntity.ok(chain);
    }

    @GetMapping("/derivatives/expiries")
    public ResponseEntity<List<LocalDate>> getAvailableExpiries(@RequestParam String underlying) {
        return ResponseEntity.ok(resolver.getAvailableExpiries(underlying));
    }

    @PostMapping("/master/rollback/{versionId}")
    public ResponseEntity<Void> rollback(@PathVariable UUID versionId) {
        masterService.rollbackToVersion(versionId);
        return ResponseEntity.ok().build();
    }
}