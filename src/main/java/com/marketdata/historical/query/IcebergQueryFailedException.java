package com.marketdata.historical.query;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

/**
 * Raised whenever {@link IcebergHistoricalQueryClient} cannot produce a trustworthy result
 * (missing jar, timeout, non-zero exit, unparsable output). Mapped to {@code 503 Service
 * Unavailable}: the request itself may be perfectly valid, but the bounded-query
 * infrastructure could not currently satisfy it — distinct from a {@code 400} (bad request)
 * or {@code 404} (no such dataset/revision).
 */
@ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
public class IcebergQueryFailedException extends RuntimeException {
    public IcebergQueryFailedException(String message) {
        super(message);
    }

    public IcebergQueryFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
