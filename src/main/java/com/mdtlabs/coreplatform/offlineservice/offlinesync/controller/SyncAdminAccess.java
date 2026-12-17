package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.commonservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;

/**
 * Admin-only gates for the Failed Sync and Sync Health APIs. Access is two independent layers, and a request
 * needs both:
 * <ol>
 * <li><b>Platform (source of truth for who may call which API):</b> {@code AuthenticationFilter} in common-service
 * runs first. Only a super user or the job user skip its {@code api_role_permission} check; every other role,
 * SUPER_ADMIN included, is refused unless a row grants it the path. No row is seeded for the Failed Sync or Sync
 * Health paths, so out of the box only super users get in.</li>
 * <li><b>This service (invariants the table cannot express):</b> the table can only grant, never deny, and its
 * result is cached for an hour, can be skipped for internal-assertion calls, and can be widened by one broad
 * pattern. So the service keeps its own check on top: a super user, or a role named in the gate's own property.
 * The job user and mobile roles are never allowed.</li>
 * </ol>
 * The two APIs have separate properties, so changing one can never change the other:
 * {@code app.failed-sync.admin-roles} (Failed Sync, empty by default) and {@code app.sync-health.admin-roles}
 * (Sync Health, SUPER_ADMIN by default).
 */
@Component
public class SyncAdminAccess {

    private static final String ROLE_PREFIX = "ROLE_";

    /**
     * Roles that never use Failed Sync, whatever the property or the permission table says (UHIS-3981). This is the
     * only role-specific rule for Failed Sync, kept in one place on purpose: it is the guarantee that neither a
     * mistaken property value nor a stray {@code api_role_permission} grant can reopen the API to these roles.
     */
    private static final Set<String> FAILED_SYNC_DENIED_ROLES = Set.of(Constants.ROLE_SUPER_ADMIN);

    private final Set<String> failedSyncRoles;

    private final Set<String> syncHealthRoles;

    public SyncAdminAccess(@Value("${app.failed-sync.admin-roles:}") String failedSyncRoles,
                           @Value("${app.sync-health.admin-roles:SUPER_ADMIN}") String syncHealthRoles) {
        Set<String> configured = parse(failedSyncRoles);
        Set<String> ignored = configured.stream().filter(FAILED_SYNC_DENIED_ROLES::contains)
                .collect(Collectors.toSet());
        if (!ignored.isEmpty()) {
            Logger.logWarn("app.failed-sync.admin-roles lists " + ignored
                    + ", which can never use Failed Sync; ignoring it. Remove it from the property.");
        }
        this.failedSyncRoles = configured.stream().filter(role -> !FAILED_SYNC_DENIED_ROLES.contains(role))
                .collect(Collectors.toSet());
        this.syncHealthRoles = parse(syncHealthRoles);
    }

    /**
     * Gate for Sync Health: a non-job super user, or a role named in {@code app.sync-health.admin-roles}.
     *
     * @throws ForbiddenException unless the caller is a non-job super user or holds an allowed role
     */
    public void requireAdmin() {
        require(syncHealthRoles);
    }

    /**
     * Gate for Failed Sync (UHIS-3981): a non-job super user, or a role named in
     * {@code app.failed-sync.admin-roles}, but never a role in {@link #FAILED_SYNC_DENIED_ROLES}.
     *
     * @throws ForbiddenException unless the caller is a non-job super user or holds an allowed role
     */
    public void requireFailedSyncAdmin() {
        require(failedSyncRoles);
    }

    private static void require(Set<String> allowedRoles) {
        UserContextDTO user = UserContextHolder.getUserDto();
        if (Objects.isNull(user) || Boolean.TRUE.equals(user.getIsJobUser())) {
            throw new ForbiddenException();
        }
        boolean allowed = Boolean.TRUE.equals(user.getIsSuperUser()) || (Objects.nonNull(user.getRoles())
                && user.getRoles().stream().anyMatch(role -> allowedRoles.contains(normalize(role.getName()))));
        if (!allowed) {
            throw new ForbiddenException();
        }
    }

    private static Set<String> parse(String roles) {
        return Stream.of(roles.split(",")).map(SyncAdminAccess::normalize).filter(role -> !role.isEmpty())
                .collect(Collectors.toSet());
    }

    private static String normalize(String role) {
        String name = Objects.isNull(role) ? "" : role.trim().toUpperCase(Locale.ROOT);
        return name.startsWith(ROLE_PREFIX) ? name.substring(ROLE_PREFIX.length()) : name;
    }
}
