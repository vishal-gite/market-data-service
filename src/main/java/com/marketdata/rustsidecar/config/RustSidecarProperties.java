package com.marketdata.rustsidecar.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Configuration for the Java-managed Rust data-plane sidecar process (Phase 3 of the
 * Service 1 implementation mandate: Java control plane <-> Rust data plane IPC).
 *
 * <p>Disabled by default ({@code enabled=false}) — the sidecar is an additive,
 * optional component. When disabled, {@code RustSidecarLifecycleManager} does not
 * start any process and the rest of Service 1 is entirely unaffected (safe degraded
 * mode by construction, not by exception-handling).</p>
 */
@Validated
@ConfigurationProperties(prefix = "marketdata.rust-sidecar")
public record RustSidecarProperties(
        boolean enabled,
        @NotBlank String binaryPath,
        @NotBlank String bindHost,
        @Min(1024) int bindPort,
        @NotBlank String kafkaBrokers,
        @NotBlank String defaultTopic,
        Duration connectTimeout,
        Duration heartbeatTimeout,
        @Min(0) int maxRestartAttempts,
        Duration restartBackoffInitial,
        Duration restartBackoffMax
) {
    public RustSidecarProperties {
        if (connectTimeout == null) {
            connectTimeout = Duration.ofSeconds(10);
        }
        if (heartbeatTimeout == null) {
            heartbeatTimeout = Duration.ofSeconds(10);
        }
        if (restartBackoffInitial == null) {
            restartBackoffInitial = Duration.ofSeconds(1);
        }
        if (restartBackoffMax == null) {
            restartBackoffMax = Duration.ofSeconds(30);
        }
    }
}
