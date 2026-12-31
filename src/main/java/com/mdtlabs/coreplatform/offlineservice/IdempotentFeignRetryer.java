package com.mdtlabs.coreplatform.offlineservice;

import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import feign.DefaultRetryer;
import feign.Request;
import feign.RetryableException;
import feign.Retryer;

/**
 * Feign retry that repeats only calls that are safe to send twice.
 *
 * <p>{@link FeignConfig} sits in the scanned application package, so this one bean is the retryer
 * for every client. Feign turns a read timeout into a {@link RetryableException} and would send
 * the same request again. That is unsafe for {@code /household/create}, {@code /patient/create},
 * {@code /follow-up/create}, {@code /rx-buddy/create}, and the other writes: the server may
 * already have saved the first try. The queue consumer retries those writes on its own, so a
 * Feign retry on top of that can send one write about 12 times.
 *
 * <p>A dropped connection on a list, criteria, or other fetch is retried, and so are auth
 * {@code /session} and {@code /authenticate}. A read timeout is not: the server may still be
 * building a large V2 response, and sending it again starts that work over. Any other POST, and
 * every PUT, PATCH, or DELETE, also stops on the first failure. Add a new read path to
 * {@link #SAFE_PATH_SUFFIXES} or a dropped connection on it will not be retried.
 */
public final class IdempotentFeignRetryer implements Retryer {

    /**
     * Path endings for calls that only read data, plus auth login and token checks.
     * {@code /list/v2} does not end with {@code /list}, so the longer endings are listed too.
     */
    private static final List<String> SAFE_PATH_SUFFIXES = List.of(
            "/list/v2",
            "/pregnancy/info/v2",
            "/list",
            "/criteria",
            "/screening-followups",
            "/assessment-followups",
            "/lost-to-followups",
            "/medical-review-followups",
            "/pregnancy/info",
            "/member-assessment-history",
            "/tenants-list",
            "/session",
            "/authenticate");

    private final long periodMillis;
    private final long maxPeriodMillis;
    private final int maxAttempts;
    private final DefaultRetryer delegate;

    public IdempotentFeignRetryer(long periodMillis, long maxPeriodMillis, int maxAttempts) {
        this.periodMillis = periodMillis;
        this.maxPeriodMillis = maxPeriodMillis;
        this.maxAttempts = maxAttempts;
        this.delegate = new DefaultRetryer(periodMillis, maxPeriodMillis, maxAttempts);
    }

    /**
     * Repeats a safe call after a dropped connection. A create, update, or other write is thrown
     * straight back, and so is a read timeout: the server may still be working, and sending the
     * same bulk read again starts that work over.
     *
     * @param exception failure Feign considers worth a retry
     */
    @Override
    public void continueOrPropagate(RetryableException exception) {
        if (!isSafeToRetry(exception) || isReadTimeout(exception)) {
            throw exception;
        }
        delegate.continueOrPropagate(exception);
    }

    /**
     * Fresh attempt counter for the next request. Feign calls this once per invocation.
     * {@link Retryer} requires this method, so it cannot be replaced by a copy factory.
     * A new instance is returned so the attempt count starts over. {@code super.clone()}
     * would keep the count already used.
     *
     * @return a new retryer with the same limits
     */
    @Override
    @SuppressWarnings({"java:S2975", "java:S1182"})
    public Retryer clone() {
        return new IdempotentFeignRetryer(periodMillis, maxPeriodMillis, maxAttempts);
    }

    /**
     * A read timeout means the bytes already left the client and the server may still be building
     * the response. "Connect timed out" is a different failure and can still be retried.
     */
    private static boolean isReadTimeout(RetryableException exception) {
        Throwable current = exception.getCause();
        while (current != null) {
            if (current instanceof SocketTimeoutException socketTimeout) {
                String message = socketTimeout.getMessage();
                return message == null || !message.toLowerCase(Locale.ROOT).contains("connect");
            }
            Throwable next = current.getCause();
            if (next == current) {
                return false;
            }
            current = next;
        }
        return false;
    }

    private static boolean isSafeToRetry(RetryableException exception) {
        Request.HttpMethod method = exception.method();
        if (isAlwaysSafeMethod(method)) {
            return true;
        }
        if (isNeverSafeMethod(method)) {
            return false;
        }
        return isSafeReadPath(exception.request().url());
    }

    private static boolean isAlwaysSafeMethod(Request.HttpMethod method) {
        return Request.HttpMethod.GET.equals(method)
                || Request.HttpMethod.HEAD.equals(method)
                || Request.HttpMethod.OPTIONS.equals(method)
                || Request.HttpMethod.TRACE.equals(method);
    }

    private static boolean isNeverSafeMethod(Request.HttpMethod method) {
        return Request.HttpMethod.PUT.equals(method)
                || Request.HttpMethod.PATCH.equals(method)
                || Request.HttpMethod.DELETE.equals(method);
    }

    private static boolean isSafeReadPath(String url) {
        String path = pathOf(url);
        return SAFE_PATH_SUFFIXES.stream().anyMatch(path::endsWith);
    }

    private static String pathOf(String url) {
        if (url.isBlank()) {
            return "";
        }
        String path;
        try {
            path = URI.create(url).getPath();
        } catch (IllegalArgumentException _) {
            return "";
        }
        if (Objects.isNull(path) || path.isBlank()) {
            return "";
        }
        if (path.length() > 1 && path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        return path.toLowerCase(Locale.ROOT);
    }
}
