package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;


import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FailedSyncRetryRequest;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncService;

class FailedSyncControllerTest {

    private final FailedSyncService service = Mockito.mock(FailedSyncService.class);

    private final FailedSyncController controller = new FailedSyncController(service,
            new SyncAdminAccess("SUPER_ADMIN, ROLE_REPORT_ADMIN", "SUPER_ADMIN, ROLE_REPORT_ADMIN"));

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
    }

    private UserContextDTO user(boolean superUser, boolean jobUser, String... roles) {
        UserContextDTO user = new UserContextDTO();
        user.setId(1L);
        user.setIsSuperUser(superUser);
        UserContextHolder.setUserDto(user);
        user.setIsJobUser(jobUser);
        user.setRoles(java.util.Arrays.stream(roles).map(name -> {
            Role role = new Role();
            role.setName(name);
            return role;
        }).toList());
        return user;
    }

    @Test
    void noUserIsForbidden() {
        assertThrows(ForbiddenException.class, () -> controller.list(null, null, null, null, null, null));
    }

    @Test
    void mobileRoleIsForbidden() {
        UserContextHolder.setUserDto(user(false, false, "ROLE_SK"));
        assertThrows(ForbiddenException.class, () -> controller.retry(null));
    }

    @Test
    void jobUserIsForbiddenEvenIfSuper() {
        UserContextHolder.setUserDto(user(true, true));
        assertThrows(ForbiddenException.class, () -> controller.list(null, null, null, null, null, null));
    }

    @Test
    void superUserAndAllowlistedRolesPass() {
        UserContextHolder.setUserDto(user(true, false));
        assertDoesNotThrow(() -> controller.list(null, null, null, null, null, null));
        assertDoesNotThrow(() -> controller.retry(null));
        UserContextHolder.setUserDto(user(false, false, "REPORT_ADMIN"));
        assertDoesNotThrow(() -> controller.list(null, null, null, null, null, null));
    }

    // ---- UHIS-3981: SUPER_ADMIN is denied on every Failed Sync endpoint; SUPER_USER and other roles are unchanged.
    // The controller above is configured with "SUPER_ADMIN, ROLE_REPORT_ADMIN", so these also prove that a
    // configuration override cannot restore SUPER_ADMIN access.

    private static final FailedSyncRetryRequest INDIVIDUAL_RETRY =
            new FailedSyncRetryRequest(List.of(1L, 2L), false, false, false, null, null, null);

    private static final FailedSyncRetryRequest BULK_RETRY =
            new FailedSyncRetryRequest(List.of(), false, true, true, 7, 50, 9L);

    @Test
    void superAdminIsForbiddenOnEveryFailedSyncEndpoint() {
        for (String roleName : new String[] {"SUPER_ADMIN", "ROLE_SUPER_ADMIN"}) {
            UserContextHolder.setUserDto(user(false, false, roleName));
            assertThrows(ForbiddenException.class, () -> controller.list(null, null, null, null, null, null));
            assertThrows(ForbiddenException.class, () -> controller.listRecovered(null, null, null, null, null, null));
            assertThrows(ForbiddenException.class, () -> controller.retry(INDIVIDUAL_RETRY));
            assertThrows(ForbiddenException.class, () -> controller.retry(BULK_RETRY));
            assertThrows(ForbiddenException.class, () -> controller.retry(null));
        }
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void superAdminIsForbiddenWithTheDefaultConfiguration() {
        FailedSyncController defaults = new FailedSyncController(service, new SyncAdminAccess("", "SUPER_ADMIN"));
        UserContextHolder.setUserDto(user(false, false, "SUPER_ADMIN"));
        assertThrows(ForbiddenException.class, () -> defaults.list(null, null, null, null, null, null));
        assertThrows(ForbiddenException.class, () -> defaults.retry(INDIVIDUAL_RETRY));
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void superUserKeepsFullAccessToEveryFailedSyncEndpoint() {
        UserContextHolder.setUserDto(user(true, false, "SUPER_USER"));

        assertDoesNotThrow(() -> controller.list(null, null, null, null, null, null));
        assertDoesNotThrow(() -> controller.listRecovered(null, null, null, null, null, null));
        assertDoesNotThrow(() -> controller.retry(INDIVIDUAL_RETRY));
        assertDoesNotThrow(() -> controller.retry(BULK_RETRY));

        Mockito.verify(service).retry(INDIVIDUAL_RETRY);
        Mockito.verify(service).retry(BULK_RETRY);
    }

    @Test
    void otherConfiguredRolesKeepAccessToEveryFailedSyncEndpoint() {
        UserContextHolder.setUserDto(user(false, false, "REPORT_ADMIN"));

        assertDoesNotThrow(() -> controller.list(null, null, null, null, null, null));
        assertDoesNotThrow(() -> controller.listRecovered(null, null, null, null, null, null));
        assertDoesNotThrow(() -> controller.retry(INDIVIDUAL_RETRY));
        assertDoesNotThrow(() -> controller.retry(BULK_RETRY));
    }

    @Test
    void rolesNotConfiguredStillGetNothing() {
        for (String roleName : new String[] {"REGION_ADMIN", "HO", "SHASTIYA_KORMI", "MIGRATION_IMPERSONATOR"}) {
            UserContextHolder.setUserDto(user(false, false, roleName));
            assertThrows(ForbiddenException.class, () -> controller.list(null, null, null, null, null, null));
            assertThrows(ForbiddenException.class, () -> controller.retry(BULK_RETRY));
        }
    }

    @Test
    void recoveredListingIsGatedLikeTheFailedListing() {
        assertThrows(ForbiddenException.class, () -> controller.listRecovered(null, null, null, null, null, null));
        UserContextHolder.setUserDto(user(false, false, "ROLE_SK"));
        assertThrows(ForbiddenException.class, () -> controller.listRecovered(null, null, null, null, null, null));
        UserContextHolder.setUserDto(user(true, true));
        assertThrows(ForbiddenException.class, () -> controller.listRecovered(null, null, null, null, null, null));
        UserContextHolder.setUserDto(user(true, false));
        assertDoesNotThrow(() -> controller.listRecovered(null, null, null, null, null, null));
        UserContextHolder.setUserDto(user(false, false, "REPORT_ADMIN"));
        assertDoesNotThrow(() -> controller.listRecovered(7, "Household", "TRANSIENT", 0, 50, null));
    }

    @Test
    void recoveredListingPassesItsFiltersStraightThrough() {
        UserContextHolder.setUserDto(user(true, false));

        controller.listRecovered(30, "Assessment", "BLANK", 100, 50, 9L);

        Mockito.verify(service).listRecovered(30, "Assessment", "BLANK", 100, 50, 9L);
    }
}
