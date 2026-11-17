package com.marketdata.ingestion.model;

public record PacketHeader(
        int packetCount,
        int rawLength
) {}