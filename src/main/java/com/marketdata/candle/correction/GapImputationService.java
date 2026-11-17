package com.marketdata.candle.correction;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Component
public class GapImputationService {

    public List<CandleBar> generateSyntheticGaps(
            long instrumentToken,
            CandleBar previousCandle,
            Instant currentBucketStart,
            TimeFrame timeFrame
    ) {
        List<CandleBar> syntheticBars = new ArrayList<>();
        Instant nextExpectedStart = previousCandle.bucketEndTime();

        while (nextExpectedStart.isBefore(currentBucketStart)) {
            Instant nextExpectedEnd = nextExpectedStart.plus(timeFrame.getDuration());

            CandleBar gapBar = CandleBar.createSyntheticGap(
                    instrumentToken,
                    nextExpectedStart,
                    nextExpectedEnd,
                    timeFrame,
                    previousCandle.close(),
                    previousCandle.openInterest()
            );

            syntheticBars.add(gapBar);
            nextExpectedStart = nextExpectedEnd;
        }

        return syntheticBars;
    }
}