package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncService;

/**
 * Admin API to find Failed offline_sync rows and re-queue them. Access is enforced by
 * {@link SyncAdminAccess#requireFailedSyncAdmin()}: super users and configured roles, never SUPER_ADMIN (UHIS-3981).
 */
@RestController
@RequestMapping("/offline-sync/failed")
public class FailedSyncController {

    private final FailedSyncService failedSyncService;

    private final SyncAdminAccess access;

    public FailedSyncController(FailedSyncService failedSyncService, SyncAdminAccess access) {
        this.failedSyncService = failedSyncService;
        this.access = access;
    }

    /**
     * Lists one page of Failed rows (no request_data), with the number of rows matching the filters. Each
     * row carries {@code updatedByUsername}, joined from {@code updated_by}.
     *
     * @param skip  rows to skip, default 0, a multiple of {@code limit}
     * @param limit rows per page, default 100, max 500
     * @param spiceUserId only rows uploaded by this user (created_by); null for everyone
     */
    @GetMapping
    public ResponseListDTO<FailedSyncDTO> list(@RequestParam(required = false) Integer sinceDays,
                                               @RequestParam(required = false) String type,
                                               @RequestParam(required = false) String category,
                                               @RequestParam(required = false) Integer skip,
                                               @RequestParam(required = false) Integer limit,
                                               @RequestParam(required = false) Long spiceUserId) {
        access.requireFailedSyncAdmin();
        return failedSyncService.listFailed(sinceDays, type, category, skip, limit, spiceUserId);
    }

    /**
     * Lists one page of rows that only reached Success because somebody retried them by hand
     * (manual_retry_count > 0), so an admin can confirm a retry worked. Takes the same filters as
     * {@link #list}, and returns the same fields; here {@code updatedByUsername} always names the user who
     * triggered that retry. No row here is retryable.
     *
     * @param sinceDays look-back window in days on updated_at, i.e. when the row succeeded
     * @param skip      rows to skip, default 0, a multiple of {@code limit}
     * @param limit     rows per page, default 100, max 500
     * @param spiceUserId only rows uploaded by this user (created_by); null for everyone
     */
    @GetMapping("/recovered")
    public ResponseListDTO<FailedSyncDTO> listRecovered(@RequestParam(required = false) Integer sinceDays,
                                                        @RequestParam(required = false) String type,
                                                        @RequestParam(required = false) String category,
                                                        @RequestParam(required = false) Integer skip,
                                                        @RequestParam(required = false) Integer limit,
                                                        @RequestParam(required = false) Long spiceUserId) {
        access.requireFailedSyncAdmin();
        return failedSyncService.listRecovered(sinceDays, type, category, skip, limit, spiceUserId);
    }

    /**
     * Re-queues Failed rows.
     */
    @PostMapping("/retry")
    public List<FailedSyncRetryResult> retry(@RequestBody(required = false) FailedSyncRetryRequest request) {
        access.requireFailedSyncAdmin();
        return failedSyncService.retry(request);
    }
}
