package com.marketdata.observability.alert;

public interface AlertNotificationChannel {
    String getChannelName();
    void dispatch(OperationalAlert alert);
}