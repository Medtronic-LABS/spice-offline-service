package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import org.springframework.integration.MessageTimeoutException;
import org.springframework.messaging.converter.MessageConversionException;

/**
 * Separates broker outages, which are retried with backoff, from poison messages, which are not.
 */
public final class PublishFailureClassifier {

    public enum Kind {
        CONNECTION,
        TIMEOUT,
        NACK,
        RETURNED,
        PERMANENT,
        TRANSIENT
    }

    private static final String RETURNED = Constants.MESSAGE_RETURNED_BY_BROKER;
    private static final String NACK = Constants.NEGATIVE_PUBLISHER_CONFIRM;
    private static final String CONFIRM_FAILED = Constants.FAILED_TO_GET_PUBLISHER_CONFIRM;
    private static final String TIMED_OUT = Constants.TIMED_OUT_AWAITING_PUBLISHER_CONFIRM;
    private static final String CONNECTION_REFUSED = "Connection refused";
    private static final String NO_ROUTE = "No route to host";
    /** The JDK's message for a socket connect timeout ({@code RABBIT_MQ_CONNECTION_TIMEOUT}), compared lower-case. */
    private static final String CONNECT_TIMED_OUT = "connect timed out";

    public Kind classify(Throwable error) {
        if (error == null) {
            return Kind.TRANSIENT;
        }
        if (isPermanent(error)) {
            return Kind.PERMANENT;
        }
        if (messageContains(error, RETURNED)) {
            return Kind.RETURNED;
        }
        if (messageContains(error, NACK) || messageContains(error, CONFIRM_FAILED)) {
            return Kind.NACK;
        }
        if (causedBy(error, MessageTimeoutException.class) || causedBy(error, TimeoutException.class)
                || messageContains(error, TIMED_OUT)) {
            return Kind.TIMEOUT;
        }
        if (isConnection(error)) {
            return Kind.CONNECTION;
        }
        return Kind.TRANSIENT;
    }

    /**
     * A down broker will fail every subsequent send the same way. Stop the batch and let the lease expire.
     */
    public boolean abortsBatch(Kind kind) {
        return kind == Kind.CONNECTION || kind == Kind.TIMEOUT;
    }

    /**
     * @param nextAttempt the attempt number this failure will be recorded as (1-based)
     */
    public boolean failsPermanently(Kind kind, int nextAttempt, int maxNackAttempts) {
        if (kind == Kind.PERMANENT) {
            return true;
        }
        return (kind == Kind.NACK || kind == Kind.RETURNED) && nextAttempt >= maxNackAttempts;
    }

    private static boolean isPermanent(Throwable error) {
        return causedBy(error, JsonProcessingException.class)
                || causedBy(error, MessageConversionException.class)
                || messageContains(error, Constants.NO_MESSAGE_BROKER)
                || messageContains(error, Constants.MALFORMED_OFFLINE_SYNC_MESSAGE);
    }

    private static boolean isConnection(Throwable error) {
        return causedBy(error, UnknownHostException.class)
                || causedBy(error, ConnectException.class)
                || causedBy(error, NoRouteToHostException.class)
                || isConnectTimeout(error)
                || messageContains(error, CONNECTION_REFUSED)
                || messageContains(error, NO_ROUTE);
    }

    /**
     * A broker that does not answer the TCP connect is as unreachable as one that refuses it. Spring AMQP wraps
     * the {@link SocketTimeoutException} in an {@code AmqpIOException}, which nothing above recognises. Only a
     * connect timeout counts: a read timeout on an open socket is left as it was.
     */
    private static boolean isConnectTimeout(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof SocketTimeoutException && current.getMessage() != null
                    && current.getMessage().toLowerCase(Locale.ROOT).contains(CONNECT_TIMED_OUT)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean causedBy(Throwable error, Class<?> type) {
        Throwable current = error;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean messageContains(Throwable error, String fragment) {
        Throwable current = error;
        while (current != null) {
            if (current.getMessage() != null && current.getMessage().contains(fragment)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
