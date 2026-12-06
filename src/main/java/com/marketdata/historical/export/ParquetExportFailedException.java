package com.marketdata.historical.export;

/** Thrown when the Parquet export subprocess fails, times out, or produces unparsable output —
 * never masked as an empty/silent result (mirrors {@code IcebergQueryFailedException}'s
 * "fail loudly" philosophy, since silent data loss on export is equally unacceptable). */
public class ParquetExportFailedException extends RuntimeException {
    public ParquetExportFailedException(String message) {
        super(message);
    }

    public ParquetExportFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
