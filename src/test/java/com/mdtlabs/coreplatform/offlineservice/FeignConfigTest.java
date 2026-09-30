package com.mdtlabs.coreplatform.offlineservice;

import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import feign.Request;
import feign.RequestInterceptor;
import feign.RequestTemplate;
import feign.RetryableException;
import feign.Retryer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mdtlabs.coreplatform.commonservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.contexts.InternalAssertionContextHolder;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.AsyncSpiceUserContextHolder;

/**
 * <p>
 * FeignConfigTest class used to test all possible positive
 * and negative cases for all methods and conditions used in FeignConfig class.
 * </p>
 *
 * @author Tamilarasi Shanmugasundaram created on July 2, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class FeignConfigTest {

    @InjectMocks
    FeignConfig feignConfig;

    @AfterEach
    void clearAsyncSpiceUserContext() {
        AsyncSpiceUserContextHolder.clear();
        InternalAssertionContextHolder.clear();
    }

    @Test
    void requestOptions() {
        ReflectionTestUtils.setField(feignConfig, TestConstants.READ_TIME_OUT, TestConstants.INT_ONE);
        ReflectionTestUtils.setField(feignConfig, TestConstants.CONNECTION_TIME_OUT, TestConstants.INT_ONE);
        Request.Options options = feignConfig.requestOptions();
        assertEquals(TestConstants.INT_ONE, options.connectTimeoutMillis());
        assertEquals(TestConstants.INT_ONE, options.readTimeoutMillis());
    }

    @Test
    void spiceUserIdHeaderInterceptor_contextSet_attachesHeaderToTheOutboundRequest() {
        AsyncSpiceUserContextHolder.set(394L);
        RequestInterceptor interceptor = feignConfig.spiceUserIdHeaderInterceptor();
        RequestTemplate requestTemplate = new RequestTemplate();

        interceptor.apply(requestTemplate);

        assertTrue(requestTemplate.headers().containsKey(Constants.HEADER_SPICE_USER_ID));
        assertEquals("394", requestTemplate.headers().get(Constants.HEADER_SPICE_USER_ID).iterator().next());
    }

    @Test
    void spiceUserIdHeaderInterceptor_contextNotSet_doesNotAddTheHeader() {
        // Every synchronous call path (which never sets this ThreadLocal) must stay unaffected.
        RequestInterceptor interceptor = feignConfig.spiceUserIdHeaderInterceptor();
        RequestTemplate requestTemplate = new RequestTemplate();

        interceptor.apply(requestTemplate);

        assertTrue(requestTemplate.headers().isEmpty());
    }

    @Test
    void retryerDoesNotRepeatACreateAfterAReadTimeout() {
        ReflectionTestUtils.setField(feignConfig, "retryPeriodMillis", 0L);
        ReflectionTestUtils.setField(feignConfig, "retryMaxPeriodMillis", 0L);
        ReflectionTestUtils.setField(feignConfig, "retryMaxAttempts", 3);
        Retryer retryer = feignConfig.retryer();
        assertEquals(IdempotentFeignRetryer.class, retryer.getClass());

        Request request = Request.create(Request.HttpMethod.POST, "http://spice-service/household/create",
                Map.of(), new byte[0], StandardCharsets.UTF_8, new RequestTemplate());
        RetryableException timeout = new RetryableException(-1, "Read timed out", Request.HttpMethod.POST,
                new SocketTimeoutException("Read timed out"), (Long) null, request);

        RetryableException thrown = assertThrows(RetryableException.class, () -> retryer.continueOrPropagate(timeout));
        assertSame(timeout, thrown);
    }

    @Test
    void internalAssertionHeaderInterceptor_contextSet_attachesHeaderToTheOutboundRequest() {
        InternalAssertionContextHolder.set(TestConstants.INTERNAL_ASSERTION);
        RequestInterceptor interceptor = feignConfig.internalAssertionHeaderInterceptor();
        RequestTemplate requestTemplate = new RequestTemplate();

        interceptor.apply(requestTemplate);

        assertTrue(requestTemplate.headers().containsKey(Constants.HEADER_INTERNAL_ASSERTION));
        assertEquals(TestConstants.INTERNAL_ASSERTION,
                requestTemplate.headers().get(Constants.HEADER_INTERNAL_ASSERTION).iterator().next());
    }

    @Test
    void internalAssertionHeaderInterceptor_contextNotSet_doesNotAddTheHeader() {
        RequestInterceptor interceptor = feignConfig.internalAssertionHeaderInterceptor();
        RequestTemplate requestTemplate = new RequestTemplate();

        interceptor.apply(requestTemplate);

        assertTrue(requestTemplate.headers().isEmpty());
    }
}
