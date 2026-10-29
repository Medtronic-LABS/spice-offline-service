package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryResult;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncService;

/**
 * Admin API to find Failed offline_sync rows and re-queue them.
 * <p>
 * The platform filter skips its per-API permission check for mobile and several web roles, and this
 * service only requires an authenticated caller, so access is enforced here: a super user, or a role named in
 * {@code app.failed-sync.admin-roles}. The job user and mobile roles are never allowed.
 * </p>
 */
@RestController
@RequestMapping("/offline-sync/failed")
public class FailedSyncController {

    private static final String ROLE_PREFIX = "ROLE_";

    private final FailedSyncService failedSyncService;

    private final Set<String> adminRoles;

    public FailedSyncController(FailedSyncService failedSyncService,
                                @Value("${app.failed-sync.admin-roles:SUPER_ADMIN}") String adminRoles) {
        this.failedSyncService = failedSyncService;
        this.adminRoles = Stream.of(adminRoles.split(",")).map(FailedSyncController::normalize)
                .filter(role -> !role.isEmpty()).collect(Collectors.toSet());
    }

    /**
     * Lists one page of Failed rows (no request_data), with the number of rows matching the filters. Each
     * row carries {@code updatedByUsername}, joined from {@code updated_by}.
     *
     * @param skip  rows to skip, default 0, a multiple of {@code limit}
     * @param limit rows per page, default 100, max 500
     */
    @GetMapping
    public ResponseListDTO<FailedSyncDTO> list(@RequestParam(required = false) Integer sinceDays,
                                               @RequestParam(required = false) String type,
                                               @RequestParam(required = false) String category,
                                               @RequestParam(required = false) Integer skip,
                                               @RequestParam(required = false) Integer limit) {
        requireAdmin();
        return failedSyncService.listFailed(sinceDays, type, category, skip, limit);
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
     */
    @GetMapping("/recovered")
    public ResponseListDTO<FailedSyncDTO> listRecovered(@RequestParam(required = false) Integer sinceDays,
                                                        @RequestParam(required = false) String type,
                                                        @RequestParam(required = false) String category,
                                                        @RequestParam(required = false) Integer skip,
                                                        @RequestParam(required = false) Integer limit) {
        requireAdmin();
        return failedSyncService.listRecovered(sinceDays, type, category, skip, limit);
    }

    /**
     * Re-queues Failed rows.
     */
    @PostMapping("/retry")
    public List<FailedSyncRetryResult> retry(@RequestBody(required = false) FailedSyncRetryRequest request) {
        requireAdmin();
        return failedSyncService.retry(request);
    }

    private void requireAdmin() {
        UserContextDTO user = UserContextHolder.getUserDto();
        if (Objects.isNull(user) || Boolean.TRUE.equals(user.getIsJobUser())) {
            throw new ForbiddenException();
        }
        boolean allowed = Boolean.TRUE.equals(user.getIsSuperUser()) || (Objects.nonNull(user.getRoles())
                && user.getRoles().stream().anyMatch(role -> adminRoles.contains(normalize(role.getName()))));
        if (!allowed) {
            throw new ForbiddenException();
        }
    }

    private static String normalize(String role) {
        String name = Objects.isNull(role) ? "" : role.trim().toUpperCase(Locale.ROOT);
        return name.startsWith(ROLE_PREFIX) ? name.substring(ROLE_PREFIX.length()) : name;
    }
}
