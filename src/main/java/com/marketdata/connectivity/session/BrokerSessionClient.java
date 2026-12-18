package com.marketdata.connectivity.session;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/** Consumer-side access to the Kite binding. Credentials never cross S1's own APIs. */
public interface BrokerSessionClient {

    Optional<Credentials> current();

    default boolean isUsable(long generation) {
        return current().filter(credentials -> credentials.generation() == generation).isPresent();
    }

    boolean claimSockets(int requested);

    void releaseSockets();

    void reportTokenRejection(long generation);

    Status status();

    record Credentials(String apiKey, String accessToken, long generation, UUID sessionId) {
        @Override
        public String toString() {
            return "Credentials[generation=" + generation + ", sessionId=" + sessionId + "]";
        }
    }

    record Status(String state, long generation, Instant expiresAt, boolean usable) {}
}
