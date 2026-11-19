package com.marketdata.publishing.dlq;

/**
 * Thrown when {@link FallbackDiskSpooler} fails to durably persist an event to the
 * emergency fallback disk spool (I/O error, permission denied, disk full, etc.).
 *
 * <p>This is the last-resort durability path for events that already failed to
 * publish to Kafka. A failure here means the event could not be preserved anywhere
 * and must be surfaced as a critical, non-silent condition to the caller (Phase 0-7
 * remediation finding D3) rather than merely logged and discarded.
 */
public class SpoolWriteException extends RuntimeException {

    public SpoolWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
