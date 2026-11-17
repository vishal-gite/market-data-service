package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.model.PacketHeader;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

@Component
public class KiteFrameParser {

    public PacketHeader extractHeader(byte[] data, int offset, int length) {
        if (length < 2) {
            return new PacketHeader(0, length);
        }
        ByteBuffer buf = ByteBuffer.wrap(data, offset, 2).order(ByteOrder.BIG_ENDIAN);
        int count = buf.getShort() & 0xFFFF;
        return new PacketHeader(count, length);
    }
}