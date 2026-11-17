package com.marketdata.observability.logging;

import org.slf4j.MDC;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.observability.tracing.TraceContext;

public final class MdcLoggingContext {

    private MdcLoggingContext() {}

    public static final String KEY_TRACE_ID = "traceId";
    public static final String KEY_TOKEN = "instrumentToken";
    public static final String KEY_CONNECTION = "connectionId";
    public static final String KEY_TRACESTATE = "tracestate";

    public static void setContext(String traceId, long instrumentToken, String connectionId) {
        if (NumericTraceIdAllocator.isValid(traceId)) MDC.put(KEY_TRACE_ID, traceId);
        if (instrumentToken > 0) MDC.put(KEY_TOKEN, String.valueOf(instrumentToken));
        if (connectionId != null) MDC.put(KEY_CONNECTION, connectionId);
    }

    public static void setContext(TraceContext context, long instrumentToken, String connectionId) {
        setContext(context.traceId(), instrumentToken, connectionId);
        MDC.put("spanId", context.spanId());
    }

    public static void clear() {
        MDC.remove(KEY_TRACE_ID);
        MDC.remove(KEY_TOKEN);
        MDC.remove(KEY_CONNECTION);
        MDC.remove("spanId");
        MDC.remove(KEY_TRACESTATE);
    }
}