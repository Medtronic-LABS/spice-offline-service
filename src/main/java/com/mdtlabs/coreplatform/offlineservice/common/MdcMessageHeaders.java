package com.mdtlabs.coreplatform.offlineservice.common;

import java.util.Map;
import java.util.UUID;

import org.slf4j.MDC;

import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

/**
 * <p>
 * Carries the log context (traceId, userId, tenantId) across the queue so a consumer's log lines share
 * the request's {@code traceId} (UHIS-3151). The ids travel in their own headers
 * ({@link MdcFilter#HEADER_REQUEST_ID}, {@link MdcFilter#HEADER_USER_ID},
 * {@link MdcFilter#HEADER_TENANT_ID}). They are for log correlation only: they are never used to
 * authenticate or authorise, and the numeric {@link Constants#FIELD_TRACE_ID} header (the
 * {@code offline_sync} row id) is unchanged and unrelated.
 * </p>
 */
public final class MdcMessageHeaders {

    private MdcMessageHeaders() {
    }

    /**
     * Adds the calling thread's MDC ids to an outgoing message's headers. An id that is not in the MDC is
     * skipped, so a message built off a request thread (a sweeper, a scheduler) simply carries none.
     *
     * @param headers the outgoing headers, changed in place
     */
    public static void copyTo(Map<String, Object> headers) {
        put(headers, MdcFilter.HEADER_REQUEST_ID, MDC.get(MdcFilter.TRACE_ID));
        put(headers, MdcFilter.HEADER_USER_ID, MDC.get(MdcFilter.USER_ID));
        put(headers, MdcFilter.HEADER_TENANT_ID, MDC.get(MdcFilter.TENANT_ID));
    }

    /**
     * Puts the context carried by an incoming message into the MDC for the current thread. A missing or
     * invalid {@code X-Request-Id} gets a generated one, so every consumer log line still has a
     * {@code traceId}. Close the returned scope to put back whatever the thread had before.
     *
     * @param headers the incoming message headers; may be null
     * @return a scope to close once the message is processed
     */
    public static Scope restoreFrom(Map<String, ?> headers) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        MDC.clear(); // start clean so a stale userId on a reused thread can't leak into this message's logs
        String requestId = read(headers, MdcFilter.HEADER_REQUEST_ID);
        MDC.put(MdcFilter.TRACE_ID, requestId != null ? requestId : UUID.randomUUID().toString());
        putIfPresent(MdcFilter.USER_ID, read(headers, MdcFilter.HEADER_USER_ID));
        putIfPresent(MdcFilter.TENANT_ID, read(headers, MdcFilter.HEADER_TENANT_ID));
        return new Scope(previous);
    }

    private static void put(Map<String, Object> headers, String name, String value) {
        if (value != null) {
            headers.put(name, value);
        }
    }

    private static void putIfPresent(String key, String value) {
        if (value != null) {
            MDC.put(key, value);
        }
    }

    /** The header value as a string, or null when absent or not safe to log (untrusted input). */
    private static String read(Map<String, ?> headers, String name) {
        Object value = headers == null ? null : headers.get(name);
        String text = value == null ? null : String.valueOf(value);
        return MdcFilter.isValid(text) ? text : null;
    }

    /** Restores the MDC the thread had before {@link #restoreFrom}. */
    public static final class Scope implements AutoCloseable {

        private final Map<String, String> previous;

        private Scope(Map<String, String> previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            if (previous == null) {
                MDC.clear();
            } else {
                MDC.setContextMap(previous);
            }
        }
    }
}
