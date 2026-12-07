package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;


import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncService;

class FailedSyncControllerTest {

    private final FailedSyncService service = Mockito.mock(FailedSyncService.class);

    private final FailedSyncController controller = new FailedSyncController(service,
            new SyncAdminAccess("SUPER_ADMIN, ROLE_REPORT_ADMIN"));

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
        UserContextHolder.setUserDto(user(false, false, "ROLE_SUPER_ADMIN"));
        assertDoesNotThrow(() -> controller.retry(null));
        UserContextHolder.setUserDto(user(false, false, "REPORT_ADMIN"));
        assertDoesNotThrow(() -> controller.list(null, null, null, null, null, null));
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
