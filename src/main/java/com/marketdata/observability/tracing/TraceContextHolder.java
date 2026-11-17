package com.marketdata.observability.tracing;

public final class TraceContextHolder {

    private TraceContextHolder() {}

    private static final ThreadLocal<TraceContext> CURRENT_CONTEXT = new ThreadLocal<>();

    public static void set(TraceContext context) {
        CURRENT_CONTEXT.set(context);
    }

    public static TraceContext get() {
        return CURRENT_CONTEXT.get();
    }

    public static void clear() {
        CURRENT_CONTEXT.remove();
    }
}