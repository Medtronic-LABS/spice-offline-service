package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.List;

/**
 * Body of {@code POST /offline-sync/failed/retry}. All fields are optional.
 *
 * @param ids          specific offline_sync ids to retry; when empty, every retryable Failed row is picked up
 * @param force        allow rows whose error looks deterministic (a retry will normally fail the same way)
 * @param includeBlank when no ids are given, also pick rows with a blank error (e.g. a JOB_USER auth outage)
 * @param includeStuck when no ids are given, also pick InProgress rows stuck past the threshold
 * @param sinceDays    when no ids are given, how far back to look (default 3, max 90)
 * @param max          maximum rows to queue in one call (default 20, max 50)
 */
public record FailedSyncRetryRequest(List<Long> ids, boolean force, boolean includeBlank,
                                     boolean includeStuck, Integer sinceDays, Integer max) {
}
