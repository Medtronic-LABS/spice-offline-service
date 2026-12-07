package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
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
}
