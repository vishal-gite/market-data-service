package com.marketdata.historical.controller.dto;

import java.util.List;

/**
 * Simple page/size pagination envelope introduced for the Batch 5.4 research-dataset discovery
 * APIs (no prior pagination convention existed in this module). {@code page} is 0-based.
 */
public record PageResponseDto<T>(
        List<T> items,
        int page,
        int size,
        long totalElements,
        int totalPages
) {
    public static <T> PageResponseDto<T> of(List<T> fullPageItems, int page, int size, long totalElements) {
        int totalPages = size <= 0 ? 0 : (int) Math.ceil(totalElements / (double) size);
        return new PageResponseDto<>(fullPageItems, page, size, totalElements, totalPages);
    }
}
