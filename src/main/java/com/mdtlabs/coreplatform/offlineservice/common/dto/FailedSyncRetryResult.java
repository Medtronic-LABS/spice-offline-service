package com.mdtlabs.coreplatform.offlineservice.common.dto;

/**
 * Outcome of retrying one row.
 *
 * @param id      offline_sync id
 * @param outcome QUEUED (re-queued, check the row later), SKIPPED (not retried, see detail) or ERROR
 * @param detail  why, or what was queued
 */
public record FailedSyncRetryResult(Long id, String outcome, String detail) {

    public static final String QUEUED = "QUEUED";
    public static final String SKIPPED = "SKIPPED";
    public static final String ERROR = "ERROR";
}
