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

    private final SyncAdminAccess access = new SyncAdminAccess("SUPER_ADMIN, ROLE_OPS_ADMIN");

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
}
