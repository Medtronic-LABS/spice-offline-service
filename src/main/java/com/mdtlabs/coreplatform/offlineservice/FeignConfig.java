package com.mdtlabs.coreplatform.offlineservice;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import feign.Request;
import feign.RequestInterceptor;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.commonservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.contexts.InternalAssertionContextHolder;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.AsyncSpiceUserContextHolder;

/**
 * Configuration class for Feign client settings.
 *
 * @author Praveen Created on 13th May 2024
 */
@Configuration
public class FeignConfig {

    @Value("${app.connectionTimeOut:30000}")
    private Integer connectionTimeOut;

    @Value("${app.readTimeOut:30000}")
    private Integer readTimeOut;

    /**
     * Provides custom configuration for Feign client request options.
     *
     * @return Request.Options object
     */
    @Bean
    public Request.Options requestOptions() {
        return new Request.Options(connectionTimeOut, TimeUnit.MILLISECONDS, readTimeOut, TimeUnit.MILLISECONDS, true); // Connect and read timeout in milliseconds
    }

    /**
     * Attaches {@link Constants#HEADER_SPICE_USER_ID} - when {@link AsyncSpiceUserContextHolder}
     * has been set for the current thread - onto this outbound Feign call, so spice-service (and,
     * forwarded from there, fhir-mapper) can resolve the real target user's own FHIR read-partition
     * district instead of the shared JOB_USER account's. Absent on every synchronous call path
     * (which never sets this ThreadLocal) - a strict no-op then.
     */
    @Bean
    public RequestInterceptor spiceUserIdHeaderInterceptor() {
        return requestTemplate -> {
            Long spiceUserId = AsyncSpiceUserContextHolder.get();
            if (Objects.nonNull(spiceUserId)) {
                requestTemplate.header(Constants.HEADER_SPICE_USER_ID, String.valueOf(spiceUserId));
            }
        };
    }

    /**
     * Attaches {@link Constants#HEADER_INTERNAL_ASSERTION} - when {@link InternalAssertionContextHolder}
     * has been set for the current thread - onto this outbound Feign call, so spice-service can
     * authenticate the request via {@code AuthenticationFilter}'s internal-assertion fast path instead
     * of round-tripping to auth-service for a full token validation on every parallel call.
     */
    @Bean
    public RequestInterceptor internalAssertionHeaderInterceptor() {
        return requestTemplate -> {
            String internalAssertion = InternalAssertionContextHolder.get();
            if (StringUtils.isNotBlank(internalAssertion)) {
                requestTemplate.header(Constants.HEADER_INTERNAL_ASSERTION, internalAssertion);
            }
        };
    }
}