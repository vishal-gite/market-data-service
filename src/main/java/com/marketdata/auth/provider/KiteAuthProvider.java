package com.marketdata.auth.provider;

import com.zerodhatech.models.Profile;
import com.zerodhatech.models.User;

public interface KiteAuthProvider {
    String getLoginUrl();
    User exchangeToken(String requestToken);
    Profile getProfile(String accessToken);
}