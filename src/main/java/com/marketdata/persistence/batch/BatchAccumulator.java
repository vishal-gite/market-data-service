package com.marketdata.persistence.batch;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class BatchAccumulator<T> {

    private final ConcurrentLinkedQueue<T> queue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger currentCount = new AtomicInteger(0);
    private final int maxCapacity;

    public BatchAccumulator(int maxCapacity) {
        this.maxCapacity = maxCapacity;
    }

    public boolean add(T item) {
        if (currentCount.get() >= maxCapacity) {
            return false; // Prevent unbounded OOM if DB is down
        }
        queue.offer(item);
        currentCount.incrementAndGet();
        return true;
    }

    public List<T> drainUpTo(int maxElements) {
        int toDrain = Math.min(currentCount.get(), maxElements);
        if (toDrain <= 0) {
            return List.of();
        }

        List<T> batch = new ArrayList<>(toDrain);
        for (int i = 0; i < toDrain; i++) {
            T item = queue.poll();
            if (item == null) {
                break;
            }
            batch.add(item);
            currentCount.decrementAndGet();
        }
        return batch;
    }

    public int size() {
        return Math.max(0, currentCount.get());
    }
}