package com.marketdata.publishing.model;

public enum PublishPriority {
    REALTIME_LOW_LATENCY,  // Normalized ticks (Loss-tolerant on fatal crashes, ultra-fast)
    CRITICAL_DURABLE       // Closed candles, System status, Rollover triggers (Zero loss)
}