package com.marketdata.instrument.provider;

import java.io.InputStream;

public interface InstrumentProvider {
    InputStream downloadInstrumentsStream();
    String getSourceUrl();
}