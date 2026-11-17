package com.marketdata.instrument.validator;

import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.parser.InstrumentParser.ParsedMasterResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@Component
public class DefaultInstrumentValidator implements InstrumentValidator {

    private static final Logger log = LoggerFactory.getLogger(DefaultInstrumentValidator.class);
    private static final int MINIMUM_EXPECTED_INSTRUMENTS = 30000;

    @Override
    public void validateMasterOrThrow(ParsedMasterResult masterResult) {
        List<Instrument> instruments = masterResult.instruments();
        List<DerivativeContract> derivatives = masterResult.derivatives();

        if (instruments == null || instruments.size() < MINIMUM_EXPECTED_INSTRUMENTS) {
            throw new MasterValidationException(String.format(
                    "Master validation failed: Insufficient records. Received %d, expected >= %d",
                    instruments != null ? instruments.size() : 0, MINIMUM_EXPECTED_INSTRUMENTS
            ));
        }

        Set<Long> tokenSet = new HashSet<>(instruments.size());
        boolean hasNifty = false;
        boolean hasBankNifty = false;

        for (Instrument inst : instruments) {
            // 1. Uniqueness test
            if (!tokenSet.add(inst.instrumentToken())) {
                log.warn("Duplicate instrument token detected in feed: {}", inst.instrumentToken());
            }

            // 2. Benchmark index presence check
            if ("NIFTY 50".equalsIgnoreCase(inst.tradingSymbol())) {
                hasNifty = true;
            }
            if ("NIFTY BANK".equalsIgnoreCase(inst.tradingSymbol())) {
                hasBankNifty = true;
            }

            // 3. Tick size sanity
            int tickSizeSign = inst.tickSize() == null ? -1 : inst.tickSize().compareTo(BigDecimal.ZERO);
            if (tickSizeSign < 0 || (inst.instrumentType() != InstrumentType.INDEX && tickSizeSign == 0)) {
                throw new MasterValidationException("Invalid tick size for tradable instrument token: " + inst.instrumentToken());
            }
        }

        if (!hasNifty || !hasBankNifty) {
            throw new MasterValidationException("Master validation failed: Core benchmark index (NIFTY/BANKNIFTY) missing!");
        }

        // 4. Validate derivatives integrity
        for (DerivativeContract dc : derivatives) {
            if (dc.isOption() && (dc.strikePrice() == null || dc.strikePrice().compareTo(BigDecimal.ZERO) <= 0)) {
                throw new MasterValidationException("Invalid strike price for option contract: " + dc.tradingSymbol());
            }
        }

        log.info("Instrument Master integrity validation PASSED: {} instruments verified.", instruments.size());
    }
}