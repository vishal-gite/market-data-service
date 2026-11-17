package com.marketdata.common.constants;

public final class ExchangeConstants {

    private ExchangeConstants() {}

    // Exchange Codes
    public static final String NSE = "NSE";
    public static final String NFO = "NFO";
    public static final String BSE = "BSE";
    public static final String BFO = "BFO";
    public static final String MCX = "MCX";

    // Standard Indices Underlyings
    public static final String UNDERLYING_NIFTY_50 = "NIFTY 50";
    public static final String UNDERLYING_NIFTY_BANK = "NIFTY BANK";
    public static final String UNDERLYING_NIFTY_FIN_SERVICE = "NIFTY FIN SERVICE";
    public static final String UNDERLYING_INDIA_VIX = "INDIA VIX";

    // Well-Known Kite Tokens for Indian Spot Indices
    public static final long TOKEN_NIFTY_50 = 256265L;
    public static final long TOKEN_NIFTY_BANK = 260105L;
    public static final long TOKEN_INDIA_VIX = 264969L;
    public static final long TOKEN_FIN_NIFTY = 257801L;

    // Currency & Strike Rules
    public static final int PAISE_PER_RUPEE = 100;
    public static final long MIN_VALID_PRICE_PAISE = 5L; // 5 paise minimum tick size
}