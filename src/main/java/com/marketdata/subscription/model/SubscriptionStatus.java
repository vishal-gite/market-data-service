package com.marketdata.subscription.model;

public enum SubscriptionStatus {
    PENDING_ADD,
    DISPATCHED,
    ACTIVE,
    PENDING_REMOVE,
    REMOVED,
    FAILED,
    SUSPENDED
}