package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.SyncHealthService;

/**
 * Admin API for the Sync operations area: how one offline app user's sync is doing. Access is enforced by
 * {@link SyncAdminAccess}, the same gate as the Failed Sync API.
 */
@RestController
@RequestMapping("/offline-sync/health")
public class SyncHealthController {

    private final SyncHealthService syncHealthService;

    private final SyncAdminAccess access;

    public SyncHealthController(SyncHealthService syncHealthService, SyncAdminAccess access) {
        this.syncHealthService = syncHealthService;
        this.access = access;
    }

    /**
     * Sync health of one SK, PO, FO or CHCP user. No request_data is ever returned.
     *
     * @param id        spice user id
     * @param sinceDays how many days back failedUploads is counted over (default 7, max 90), matching Failed
     *                  Sync's own sinceDays filter so a link built from the response shows the same count
     */
    @GetMapping("/users/{id}")
    public SyncHealthDTO getUserHealth(@PathVariable Long id, @RequestParam(required = false) Integer sinceDays) {
        access.requireAdmin();
        return syncHealthService.getUserHealth(id, sinceDays);
    }
}
