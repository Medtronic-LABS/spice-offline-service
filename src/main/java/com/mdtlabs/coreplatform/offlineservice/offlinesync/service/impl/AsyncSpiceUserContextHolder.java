package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

/**
 * <p>
 * Carries the real target user's own DB user id across a single downstream Feign call made from
 * the async offline-sync RabbitMQ consumer, mirroring {@code UserContextHolder}'s own
 * {@code ThreadLocal} shape. The consumer thread has no security context of its own to forward
 * (Spring Cloud Stream/AMQP doesn't propagate it across the queue boundary - see
 * {@code OfflineSyncServiceImpl.getAccessToken}), so every downstream call authenticates as the
 * shared JOB_USER account regardless; this lets fhir-mapper resolve and use the *real* target
 * user's own FHIR read-partition district instead of JOB_USER's, without touching JOB_USER's own
 * authentication at all - see {@code FeignConfig.spiceUserIdHeaderForwardingInterceptor} (spice-
 * service) and {@code JobUserDistrictOverrideFilter} (fhir-mapper).
 * </p>
 * <p>
 * Callers must set this immediately before the downstream call and clear it in a {@code finally}
 * block right after, since a single offline-sync message can process records for several
 * different real users in sequence on the same thread.
 * </p>
 */
public final class AsyncSpiceUserContextHolder {

    private static final ThreadLocal<Long> SPICE_USER_ID = new ThreadLocal<>();

    private AsyncSpiceUserContextHolder() {
    }

    public static void set(Long spiceUserId) {
        SPICE_USER_ID.set(spiceUserId);
    }

    public static Long get() {
        return SPICE_USER_ID.get();
    }

    public static void clear() {
        SPICE_USER_ID.remove();
    }
}
