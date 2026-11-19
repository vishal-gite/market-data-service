package com.marketdata.connectivity.rust;

/**
 * Thrown when {@link RawFrameDiskSpooler} fails to durably persist a raw provider
 * frame. A failure here means a frame that could not be forwarded to the Rust
 * sidecar (and has no Java-side decoder, e.g. Dhan/Angel One) also has no
 * remaining recovery path and must be treated as a critical, non-silent loss.
 */
public class RawFrameSpoolException extends RuntimeException {

    public RawFrameSpoolException(String message, Throwable cause) {
        super(message, cause);
    }
}
