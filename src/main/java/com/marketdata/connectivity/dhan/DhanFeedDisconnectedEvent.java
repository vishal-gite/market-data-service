package com.marketdata.connectivity.dhan;

import com.marketdata.connectivity.model.ConnectionIdentifier;

/** Published when Dhan sends a Feed Disconnect (response code 50) packet on a connection. */
public record DhanFeedDisconnectedEvent(ConnectionIdentifier connectionId, int reasonCode) {
}
