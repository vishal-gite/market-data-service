package com.marketdata.historical.manifest;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DatasetCompletenessStatusTest {

    @Test
    void completeWhenNoFailuresAndNothingPending() {
        assertEquals(DatasetCompletenessStatus.COMPLETE,
                DatasetCompletenessStatus.fromChunkCounts(10, 0, 0));
    }

    @Test
    void partialWhenSomeSucceededButOthersFailed() {
        assertEquals(DatasetCompletenessStatus.PARTIAL,
                DatasetCompletenessStatus.fromChunkCounts(8, 2, 0));
    }

    @Test
    void partialWhenSomeSucceededButOthersStillPending() {
        assertEquals(DatasetCompletenessStatus.PARTIAL,
                DatasetCompletenessStatus.fromChunkCounts(5, 0, 3));
    }

    @Test
    void failedWhenNoChunksSucceededEvenIfNonePending() {
        assertEquals(DatasetCompletenessStatus.FAILED,
                DatasetCompletenessStatus.fromChunkCounts(0, 4, 0));
    }

    @Test
    void failedWhenNoChunksSucceededAndSomeFailedOrPending() {
        assertEquals(DatasetCompletenessStatus.FAILED,
                DatasetCompletenessStatus.fromChunkCounts(0, 2, 1));
    }
}
