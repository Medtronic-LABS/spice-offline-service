package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncHealthDTO;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.SyncHealthService;

class SyncHealthControllerTest {

    private final SyncHealthService service = Mockito.mock(SyncHealthService.class);

    private final SyncAdminAccess access = Mockito.mock(SyncAdminAccess.class);

    private final SyncHealthController controller = new SyncHealthController(service, access);

    @Test
    void nonAdminNeverReachesTheService() {
        Mockito.doThrow(new ForbiddenException()).when(access).requireAdmin();

        assertThrows(ForbiddenException.class, () -> controller.getUserHealth(5L, null));
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void adminGetsTheServicesAnswer() {
        SyncHealthDTO dto = Mockito.mock(SyncHealthDTO.class);
        Mockito.when(service.getUserHealth(5L, null)).thenReturn(dto);

        assertSame(dto, controller.getUserHealth(5L, null));
    }

    @Test
    void sinceDaysIsPassedThroughToTheService() {
        SyncHealthDTO dto = Mockito.mock(SyncHealthDTO.class);
        Mockito.when(service.getUserHealth(5L, 30)).thenReturn(dto);

        assertSame(dto, controller.getUserHealth(5L, 30));
    }

    // ---- UHIS-3981: Failed Sync no longer admits SUPER_ADMIN, but Sync Health (the real gate) must still do so.

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
    }

    private static void caller(boolean superUser, String roleName) {
        UserContextDTO user = new UserContextDTO();
        user.setId(1L);
        user.setIsSuperUser(superUser);
        user.setIsJobUser(false);
        Role role = new Role();
        role.setName(roleName);
        user.setRoles(java.util.List.of(role));
        UserContextHolder.setUserDto(user);
    }

    @Test
    void superAdminAndSuperUserStillReadSyncHealthThroughTheRealGate() {
        SyncHealthController real = new SyncHealthController(service, new SyncAdminAccess("", "SUPER_ADMIN"));
        SyncHealthDTO dto = Mockito.mock(SyncHealthDTO.class);
        Mockito.when(service.getUserHealth(5L, null)).thenReturn(dto);

        caller(false, "SUPER_ADMIN");
        assertSame(dto, real.getUserHealth(5L, null));
        caller(true, "SUPER_USER");
        assertSame(dto, real.getUserHealth(5L, null));
    }

    @Test
    void otherRolesStillCannotReadSyncHealthThroughTheRealGate() {
        SyncHealthController real = new SyncHealthController(service, new SyncAdminAccess("", "SUPER_ADMIN"));

        caller(false, "REGION_ADMIN");
        assertThrows(ForbiddenException.class, () -> real.getUserHealth(5L, null));
        Mockito.verifyNoInteractions(service);
    }
}
