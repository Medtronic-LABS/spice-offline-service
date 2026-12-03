package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;

/**
 * Admin-only gate shared by the Failed Sync and Sync Health APIs.
 * <p>
 * The platform filter skips its per-API permission check for mobile and several web roles, and this
 * service only requires an authenticated caller, so access is enforced here: a super user, or a role named in
 * {@code app.failed-sync.admin-roles}. The job user and mobile roles are never allowed.
 * </p>
 */
@Component
public class SyncAdminAccess {

    private static final String ROLE_PREFIX = "ROLE_";

    private final Set<String> adminRoles;

    public SyncAdminAccess(@Value("${app.failed-sync.admin-roles:SUPER_ADMIN}") String adminRoles) {
        this.adminRoles = Stream.of(adminRoles.split(",")).map(SyncAdminAccess::normalize)
                .filter(role -> !role.isEmpty()).collect(Collectors.toSet());
    }

    /**
     * @throws ForbiddenException unless the caller is a non-job super user or holds an allowed role
     */
    public void requireAdmin() {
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
