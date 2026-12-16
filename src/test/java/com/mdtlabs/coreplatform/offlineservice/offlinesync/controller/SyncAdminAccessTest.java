package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;

class SyncAdminAccessTest {

    private final SyncAdminAccess access = new SyncAdminAccess("SUPER_ADMIN, ROLE_OPS_ADMIN",
            "SUPER_ADMIN, ROLE_OPS_ADMIN");

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
    }

    private void caller(boolean superUser, boolean jobUser, String... roles) {
        UserContextDTO user = new UserContextDTO();
        user.setId(1L);
        user.setIsSuperUser(superUser);
        user.setIsJobUser(jobUser);
        user.setRoles(Arrays.stream(roles).map(name -> {
            Role role = new Role();
            role.setName(name);
            return role;
        }).toList());
        UserContextHolder.setUserDto(user);
    }

    @Test
    void noCallerIsForbidden() {
        assertThrows(ForbiddenException.class, access::requireAdmin);
    }

    @Test
    void jobUserIsForbiddenEvenIfSuper() {
        caller(true, true);
        assertThrows(ForbiddenException.class, access::requireAdmin);
    }

    @Test
    void appRolesAreForbidden() {
        caller(false, false, "ROLE_SHASTIYA_KORMI", "PO");
        assertThrows(ForbiddenException.class, access::requireAdmin);
    }

    @Test
    void superUserAndListedRolesPassWithOrWithoutPrefix() {
        caller(true, false);
        assertDoesNotThrow(access::requireAdmin);
        caller(false, false, "SUPER_ADMIN");
        assertDoesNotThrow(access::requireAdmin);
        caller(false, false, "ROLE_OPS_ADMIN");
        assertDoesNotThrow(access::requireAdmin);
        caller(false, false, "ops_admin");
        assertDoesNotThrow(access::requireAdmin);
    }

    // ---- UHIS-3981: Failed Sync never admits SUPER_ADMIN; Sync Health (requireAdmin) is unchanged.

    @Test
    void failedSyncGateDeniesSuperAdminEvenWhenTheConfigNamesIt() {
        for (String roleName : new String[] {"SUPER_ADMIN", "ROLE_SUPER_ADMIN", "super_admin"}) {
            caller(false, false, roleName);
            assertThrows(ForbiddenException.class, access::requireFailedSyncAdmin);
        }
        caller(false, false, "SUPER_ADMIN");
        SyncAdminAccess defaults = new SyncAdminAccess("", "SUPER_ADMIN");
        assertThrows(ForbiddenException.class, defaults::requireFailedSyncAdmin);
    }

    @Test
    void syncHealthGateStillAdmitsSuperAdmin() {
        caller(false, false, "SUPER_ADMIN");
        assertDoesNotThrow(access::requireAdmin);
        caller(false, false, "ROLE_SUPER_ADMIN");
        assertDoesNotThrow(() -> new SyncAdminAccess("", "SUPER_ADMIN").requireAdmin());
    }

    @Test
    void failedSyncGateKeepsSuperUserAndOtherConfiguredRoles() {
        caller(true, false, "SUPER_USER");
        assertDoesNotThrow(access::requireFailedSyncAdmin);
        caller(false, false, "ROLE_OPS_ADMIN");
        assertDoesNotThrow(access::requireFailedSyncAdmin);
        caller(false, false, "ops_admin");
        assertDoesNotThrow(access::requireFailedSyncAdmin);
    }

    @Test
    void failedSyncGateStillDeniesEveryoneElse() {
        assertThrows(ForbiddenException.class, access::requireFailedSyncAdmin);
        caller(true, true, "SUPER_USER");
        assertThrows(ForbiddenException.class, access::requireFailedSyncAdmin);
        caller(false, false, "ROLE_SHASTIYA_KORMI", "PO");
        assertThrows(ForbiddenException.class, access::requireFailedSyncAdmin);
        caller(false, false, "REGION_ADMIN");
        assertThrows(ForbiddenException.class, access::requireFailedSyncAdmin);
    }

    @Test
    void aSuperAdminHoldingAnotherConfiguredRoleKeepsThatRolesAccess() {
        caller(false, false, "SUPER_ADMIN", "OPS_ADMIN");
        assertDoesNotThrow(access::requireFailedSyncAdmin);
    }

    // ---- Separate properties: Failed Sync and Sync Health are configured independently.

    @Test
    void failedSyncAndSyncHealthRolesAreConfiguredIndependently() {
        SyncAdminAccess split = new SyncAdminAccess("OPS_ADMIN", "SUPER_ADMIN");

        caller(false, false, "SUPER_ADMIN");
        assertThrows(ForbiddenException.class, split::requireFailedSyncAdmin);
        assertDoesNotThrow(split::requireAdmin);

        caller(false, false, "OPS_ADMIN");
        assertDoesNotThrow(split::requireFailedSyncAdmin);
        assertThrows(ForbiddenException.class, split::requireAdmin);
    }

    @Test
    void anEmptyFailedSyncPropertyAdmitsOnlySuperUsers() {
        SyncAdminAccess shipped = new SyncAdminAccess("", "SUPER_ADMIN");

        caller(true, false, "SUPER_USER");
        assertDoesNotThrow(shipped::requireFailedSyncAdmin);
        for (String roleName : new String[] {"SUPER_ADMIN", "REGION_ADMIN", "HO", "OPS_ADMIN", "SHASTIYA_KORMI"}) {
            caller(false, false, roleName);
            assertThrows(ForbiddenException.class, shipped::requireFailedSyncAdmin);
        }
        caller(true, true, "SUPER_USER");
        assertThrows(ForbiddenException.class, shipped::requireFailedSyncAdmin);
    }

    @Test
    void anEmptySyncHealthPropertyLeavesFailedSyncAlone() {
        SyncAdminAccess noHealthRoles = new SyncAdminAccess("OPS_ADMIN", "");

        caller(true, false, "SUPER_USER");
        assertDoesNotThrow(noHealthRoles::requireAdmin);
        assertDoesNotThrow(noHealthRoles::requireFailedSyncAdmin);
        caller(false, false, "SUPER_ADMIN");
        assertThrows(ForbiddenException.class, noHealthRoles::requireAdmin);
        assertThrows(ForbiddenException.class, noHealthRoles::requireFailedSyncAdmin);
        caller(false, false, "OPS_ADMIN");
        assertDoesNotThrow(noHealthRoles::requireFailedSyncAdmin);
    }

    // ---- A denied role in the property is ignored, and said so at startup rather than silently.

    @Test
    void listingSuperAdminForFailedSyncIsIgnoredWithAStartupWarning() {
        ch.qos.logback.classic.Logger root = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory
                .getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> appender =
                new ch.qos.logback.core.read.ListAppender<>();
        appender.start();
        root.addAppender(appender);
        try {
            SyncAdminAccess listed = new SyncAdminAccess("SUPER_ADMIN, OPS_ADMIN", "SUPER_ADMIN");
            new SyncAdminAccess("OPS_ADMIN", "SUPER_ADMIN");

            long warnings = appender.list.stream()
                    .filter(e -> e.getLevel() == ch.qos.logback.classic.Level.WARN)
                    .filter(e -> e.getFormattedMessage().contains("app.failed-sync.admin-roles")
                            && e.getFormattedMessage().contains("SUPER_ADMIN"))
                    .count();
            org.junit.jupiter.api.Assertions.assertEquals(1, warnings,
                    "exactly one warning, for the construction that listed SUPER_ADMIN");

            caller(false, false, "SUPER_ADMIN");
            assertThrows(ForbiddenException.class, listed::requireFailedSyncAdmin);
            caller(false, false, "OPS_ADMIN");
            assertDoesNotThrow(listed::requireFailedSyncAdmin);
        } finally {
            root.detachAppender(appender);
        }
    }
}
