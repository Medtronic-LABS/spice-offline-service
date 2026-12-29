package com.mdtlabs.coreplatform.offlineservice;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.stream.Stream;

import feign.Request;
import feign.RequestTemplate;
import feign.RetryableException;
import feign.Retryer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks that a dropped connection is retried only for fetch calls, and that a read timeout
 * is never sent again.
 */
class IdempotentFeignRetryerTest {

    @ParameterizedTest(name = "{0} {1} is not retried")
    @MethodSource("writes")
    void readTimeoutOnAWriteIsNotSentAgain(Request.HttpMethod method, String path) {
        Retryer retryer = retryer();
        RetryableException timeout = timeout(method, path);

        RetryableException thrown = assertThrows(RetryableException.class,
                () -> retryer.continueOrPropagate(timeout));
        assertSame(timeout, thrown);
    }

    @ParameterizedTest(name = "dropped connection on {0} {1} is not retried")
    @MethodSource("writes")
    void droppedConnectionOnAWriteIsNotSentAgain(Request.HttpMethod method, String path) {
        Retryer retryer = retryer();
        RetryableException dropped = connectionFailure(method, path);

        assertSame(dropped, assertThrows(RetryableException.class, () -> retryer.continueOrPropagate(dropped)));
    }

    @ParameterizedTest(name = "{0} {1} is retried")
    @MethodSource("reads")
    void droppedConnectionOnAFetchIsRetried(Request.HttpMethod method, String path) {
        Retryer retryer = retryer();
        assertDoesNotThrow(() -> retryer.continueOrPropagate(connectionFailure(method, path)));
    }

    @ParameterizedTest(name = "read timeout on {0} is not retried")
    @MethodSource("readTimeoutsThatAreNotRetried")
    void readTimeoutIsNotSentAgain(String path) {
        Retryer retryer = retryer();
        RetryableException timeout = timeout(Request.HttpMethod.POST, path);

        assertSame(timeout, assertThrows(RetryableException.class, () -> retryer.continueOrPropagate(timeout)));
    }

    @Test
    void connectTimeoutOnABulkFetchIsRetried() {
        Retryer retryer = retryer();
        assertDoesNotThrow(() -> retryer.continueOrPropagate(connectTimeout(Request.HttpMethod.POST, "/household/list/v2")));
    }

    @Test
    void fetchStopsAfterTheConfiguredAttempts() {
        Retryer retryer = new IdempotentFeignRetryer(0, 0, 2);
        assertDoesNotThrow(() -> retryer.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list")));
        RetryableException secondFailure = connectionFailure(Request.HttpMethod.POST, "/household/list");
        assertSame(secondFailure,
                assertThrows(RetryableException.class, () -> retryer.continueOrPropagate(secondFailure)));
    }

    @Test
    void firstRetryWaitsOneAndAHalfTimesThePeriod() {
        Retryer retryer = new IdempotentFeignRetryer(4, 100, 3);

        retryer.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list"));

        assertEquals(6L, requestedWaitMillis(retryer));
    }

    @Test
    void laterRetryWaitsNoLongerThanTheMaximumPeriod() {
        Retryer retryer = new IdempotentFeignRetryer(4, 7, 3);

        retryer.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list"));
        long firstWait = requestedWaitMillis(retryer);
        retryer.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list"));
        long secondWait = requestedWaitMillis(retryer) - firstWait;

        assertEquals(6L, firstWait);
        // 4 * 1.5 * 1.5 = 9, cut down to the maximum of 7
        assertEquals(7L, secondWait);
    }

    @Test
    void cloneStartsTheAttemptCountOver() {
        Retryer used = new IdempotentFeignRetryer(0, 0, 2);
        used.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list"));
        RetryableException secondFailure = connectionFailure(Request.HttpMethod.POST, "/household/list");
        assertThrows(RetryableException.class, () -> used.continueOrPropagate(secondFailure));

        Retryer fresh = used.clone();
        assertDoesNotThrow(() -> fresh.continueOrPropagate(connectionFailure(Request.HttpMethod.POST, "/household/list")));
    }

    @Test
    void blankUrlIsNotRetried() {
        Retryer retryer = retryer();
        Request request = Request.create(Request.HttpMethod.POST, "", Map.of(), new byte[0], StandardCharsets.UTF_8,
                new RequestTemplate());
        RetryableException timeout = new RetryableException(-1, "Read timed out", Request.HttpMethod.POST,
                new SocketTimeoutException("Read timed out"), (Long) null, request);
        assertSame(timeout, assertThrows(RetryableException.class, () -> retryer.continueOrPropagate(timeout)));
    }

    private static Retryer retryer() {
        return new IdempotentFeignRetryer(0, 0, 3);
    }

    /**
     * Total wait Feign has asked for so far. This is the computed delay, not measured time, so a
     * slow machine cannot change it.
     */
    private static long requestedWaitMillis(Retryer retryer) {
        Object delegate = ReflectionTestUtils.getField(retryer, "delegate");
        return (long) ReflectionTestUtils.getField(delegate, "sleptForMillis");
    }

    private static RetryableException timeout(Request.HttpMethod method, String path) {
        return failure(method, path, "Read timed out", new SocketTimeoutException("Read timed out"));
    }

    private static RetryableException connectTimeout(Request.HttpMethod method, String path) {
        return failure(method, path, "Connect timed out", new SocketTimeoutException("Connect timed out"));
    }

    private static RetryableException connectionFailure(Request.HttpMethod method, String path) {
        return failure(method, path, "Connection refused", new ConnectException("Connection refused"));
    }

    private static RetryableException failure(Request.HttpMethod method, String path, String message,
                                              Exception cause) {
        String url = path.startsWith("/") ? "http://spice-service" + path : path;
        Request request = Request.create(method, url, Map.of(), new byte[0], StandardCharsets.UTF_8,
                new RequestTemplate());
        return new RetryableException(-1, message, method, cause, (Long) null, request);
    }

    private static Stream<Arguments> readTimeoutsThatAreNotRetried() {
        return Stream.of(
                Arguments.of("/household/list/v2"),
                Arguments.of("http://spice-service"),
                Arguments.of("http://spice-service/household/list|bad"),
                Arguments.of("/household/create?trace=1"));
    }

    private static Stream<Arguments> writes() {
        return Stream.of(
                Arguments.of(Request.HttpMethod.POST, "/household/create"),
                Arguments.of(Request.HttpMethod.POST, "/household/create-member"),
                Arguments.of(Request.HttpMethod.POST, "/household/update"),
                Arguments.of(Request.HttpMethod.POST, "/household/update-member"),
                Arguments.of(Request.HttpMethod.POST, "/assessment/create"),
                Arguments.of(Request.HttpMethod.POST, "/patient/create"),
                Arguments.of(Request.HttpMethod.POST, "/patient/update-deceased"),
                Arguments.of(Request.HttpMethod.POST, "/household/member/update-signature"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/create"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/update"),
                Arguments.of(Request.HttpMethod.PUT, "/call-register"),
                Arguments.of(Request.HttpMethod.POST, "/household-member-link/update-member"),
                Arguments.of(Request.HttpMethod.POST, "/rx-buddy/create"),
                Arguments.of(Request.HttpMethod.POST, "/rx-buddy/update-followup"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/close"),
                Arguments.of(Request.HttpMethod.PATCH, "/household/list"),
                Arguments.of(Request.HttpMethod.DELETE, "/household/list"),
                Arguments.of(Request.HttpMethod.POST, "mailto:user@example.com"),
                Arguments.of(Request.HttpMethod.POST, "http://spice-service/"));
    }

    private static Stream<Arguments> reads() {
        return Stream.of(
                Arguments.of(Request.HttpMethod.POST, "/household/list"),
                Arguments.of(Request.HttpMethod.POST, "/household/list/v2"),
                Arguments.of(Request.HttpMethod.POST, "/household/member/list"),
                Arguments.of(Request.HttpMethod.POST, "/household/member/list/v2"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/list"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/list/v2"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/criteria"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/offline/screening-followups"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/offline/assessment-followups"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/offline/lost-to-followups"),
                Arguments.of(Request.HttpMethod.POST, "/follow-up/offline/medical-review-followups"),
                Arguments.of(Request.HttpMethod.POST, "/patient/pregnancy/info"),
                Arguments.of(Request.HttpMethod.POST, "/patient/pregnancy/info/v2"),
                Arguments.of(Request.HttpMethod.POST, "/patient/member-assessment-history"),
                Arguments.of(Request.HttpMethod.POST, "/patient/offline/list"),
                Arguments.of(Request.HttpMethod.POST, "/healthfacility/tenants-list"),
                Arguments.of(Request.HttpMethod.POST, "/cql/anc-result/list"),
                Arguments.of(Request.HttpMethod.POST, "/session"),
                Arguments.of(Request.HttpMethod.POST, "/authenticate"),
                Arguments.of(Request.HttpMethod.GET, "/household/create"),
                Arguments.of(Request.HttpMethod.HEAD, "/household/list"),
                Arguments.of(Request.HttpMethod.OPTIONS, "/household/list"),
                Arguments.of(Request.HttpMethod.TRACE, "/household/list"),
                Arguments.of(Request.HttpMethod.POST, "http://spice-service/household/list?page=2"),
                Arguments.of(Request.HttpMethod.POST, "/household/list/"));
    }
}
