package com.marketdata.candle.validator;

import com.marketdata.candle.model.CandleBar;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class DefaultCandleIntegrityValidator implements CandleIntegrityValidator {

    private static final Logger log = LoggerFactory.getLogger(DefaultCandleIntegrityValidator.class);

    @Override
    public boolean isValid(CandleBar c) {
        if (c == null) return false;

        BigDecimal o = c.open();
        BigDecimal h = c.high();
        BigDecimal l = c.low();
        BigDecimal cl = c.close();

        if (o == null || h == null || l == null || cl == null) {
            return false;
        }

        // OHLC Structural Laws
        boolean highValid = h.compareTo(o) >= 0 && h.compareTo(cl) >= 0 && h.compareTo(l) >= 0;
        boolean lowValid = l.compareTo(o) <= 0 && l.compareTo(cl) <= 0;
        boolean volumeValid = c.volume() >= 0;

        return highValid && lowValid && volumeValid;
    }

    @Override
    public void validateOrThrow(CandleBar c) {
        if (!isValid(c)) {
            log.error("CORRUPT CANDLE INVARIANT DETECTED: Token={}, Bucket={}, O={}, H={}, L={}, C={}, Vol={}",
                    c.instrumentToken(), c.bucketStartTime(), c.open(), c.high(), c.low(), c.close(), c.volume());
            throw new IllegalArgumentException("Candle violates OHLC fundamental price bounds: " + c);
        }
    }
}