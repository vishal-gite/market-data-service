package com.marketdata.common.constants;

public final class SystemConstants {

    private SystemConstants() {}

    // Ingestion RingBuffer default power-of-two size
    public static final int DEFAULT_RING_BUFFER_CAPACITY = 65536;

    // High throughput batch parameters
    public static final int DEFAULT_JDBC_BATCH_SIZE = 1000;
    public static final int DEFAULT_KAFKA_BATCH_BYTES = 65536; // 64 KB
    public static final int DEFAULT_KAFKA_LINGER_MS = 5;

    // Maximum tokens allowed per WebSocket link by Kite
    public static final int MAX_KITE_WS_TOKENS_PER_CONNECTION = 3000;
}