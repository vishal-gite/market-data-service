package com.marketdata.connectivity.health;

import com.marketdata.connectivity.model.ConnectionHealthSnapshot;
import com.marketdata.connectivity.model.ConnectionIdentifier;

import java.util.List;

public interface ConnectionHealthMonitor {
    ConnectionHealthSnapshot inspect(ConnectionIdentifier id);
    List<ConnectionHealthSnapshot> inspectAll();
    void auditLiveness();
}