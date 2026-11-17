package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;

import java.util.List;

public interface PacketDecoder {
    List<RawQuotePacket> decode(RawPacketEnvelope envelope);
}