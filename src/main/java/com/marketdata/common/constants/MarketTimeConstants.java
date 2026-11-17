package com.marketdata.common.constants;

import java.time.LocalTime;
import java.time.ZoneId;

public final class MarketTimeConstants {

    private MarketTimeConstants() {}

    // Timezone strictly locked to Indian Standard Time (IST)
    public static final ZoneId IST_ZONE_ID = ZoneId.of("Asia/Kolkata");

    // Standard Session Windows (IST)
    public static final LocalTime PRE_OPEN_START = LocalTime.of(9, 0, 0);
    public static final LocalTime PRE_OPEN_ORDER_DISCOVERY_END = LocalTime.of(9, 8, 0);
    public static final LocalTime REGULAR_SESSION_START = LocalTime.of(9, 15, 0);
    public static final LocalTime REGULAR_SESSION_END = LocalTime.of(15, 30, 0);
    public static final LocalTime POST_CLOSE_END = LocalTime.of(16, 0, 0);

    // Commodity Session (MCX) Extension Bounds
    public static final LocalTime MCX_SESSION_END_STANDARD = LocalTime.of(23, 30, 0);
    public static final LocalTime MCX_SESSION_END_DAYLIGHT = LocalTime.of(23, 55, 0);

    // Latency Drift Ceilings
    public static final long MAX_PERMISSIBLE_CLOCK_SKEW_MS = 1500L;
    public static final long MAX_STALE_TICK_AGE_MS = 15000L;
}