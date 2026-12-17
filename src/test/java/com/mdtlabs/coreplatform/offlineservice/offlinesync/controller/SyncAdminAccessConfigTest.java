package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;

import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.Role;

/**
 * UHIS-3981: what the shipped {@code application.yml} resolves to, and what the gate then does with it, for the
 * environment variables an operator might set. The properties are resolved from the real file, so a change to
 * the defaults or the fallback chain fails here.
 */
class SyncAdminAccessConfigTest {

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
    }

    private static StandardEnvironment environmentWith(Map<String, Object> variables) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        // Only the variables this test sets are visible: not the developer's or CI's own environment.
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().addFirst(new MapPropertySource("variables", variables));
        List<PropertySource<?>> yaml = new YamlPropertySourceLoader().load("application",
                new FileSystemResource("src/main/resources/application.yml"));
        yaml.forEach(environment.getPropertySources()::addLast);
        return environment;
    }

    private static SyncAdminAccess gateFor(StandardEnvironment environment) {
        return new SyncAdminAccess(environment.getProperty("app.failed-sync.admin-roles", ""),
                environment.getProperty("app.sync-health.admin-roles", ""));
    }

    private static void caller(boolean superUser, String... roles) {
        UserContextDTO user = new UserContextDTO();
        user.setId(1L);
        user.setIsSuperUser(superUser);
        user.setIsJobUser(false);
        user.setRoles(Arrays.stream(roles).map(name -> {
            Role role = new Role();
            role.setName(name);
            return role;
        }).toList());
        UserContextHolder.setUserDto(user);
    }

    private static void assertFailedSync(SyncAdminAccess gate, boolean superUser, String role, boolean allowed) {
        caller(superUser, role);
        if (allowed) {
            assertDoesNotThrow(gate::requireFailedSyncAdmin, role + " on Failed Sync");
        } else {
            assertThrows(ForbiddenException.class, gate::requireFailedSyncAdmin, role + " on Failed Sync");
        }
    }

    private static void assertSyncHealth(SyncAdminAccess gate, boolean superUser, String role, boolean allowed) {
        caller(superUser, role);
        if (allowed) {
            assertDoesNotThrow(gate::requireAdmin, role + " on Sync Health");
        } else {
            assertThrows(ForbiddenException.class, gate::requireAdmin, role + " on Sync Health");
        }
    }

    @Test
    void shippedDefaultsGiveFailedSyncNoRolesAndSyncHealthItsCurrentSuperAdmin() throws IOException {
        StandardEnvironment env = environmentWith(Map.of());

        assertEquals("", env.getProperty("app.failed-sync.admin-roles"));
        assertEquals("SUPER_ADMIN", env.getProperty("app.sync-health.admin-roles"));

        SyncAdminAccess gate = gateFor(env);
        assertFailedSync(gate, true, "SUPER_USER", true);
        assertFailedSync(gate, false, "SUPER_ADMIN", false);
        assertFailedSync(gate, false, "REGION_ADMIN", false);
        assertSyncHealth(gate, true, "SUPER_USER", true);
        assertSyncHealth(gate, false, "SUPER_ADMIN", true);
        assertSyncHealth(gate, false, "REGION_ADMIN", false);
    }

    @Test
    void theOldSharedVariableCannotRestoreSuperAdminOnFailedSyncAndStillDrivesSyncHealth() throws IOException {
        StandardEnvironment env = environmentWith(Map.of("FAILED_SYNC_ADMIN_ROLES", "SUPER_ADMIN,OPS_ADMIN"));

        // Both properties follow the old variable, exactly as Sync Health did before the split.
        assertEquals("SUPER_ADMIN,OPS_ADMIN", env.getProperty("app.failed-sync.admin-roles"));
        assertEquals("SUPER_ADMIN,OPS_ADMIN", env.getProperty("app.sync-health.admin-roles"));

        SyncAdminAccess gate = gateFor(env);
        assertFailedSync(gate, false, "SUPER_ADMIN", false);
        assertFailedSync(gate, false, "OPS_ADMIN", true);
        assertFailedSync(gate, true, "SUPER_USER", true);
        assertSyncHealth(gate, false, "SUPER_ADMIN", true);
        assertSyncHealth(gate, false, "OPS_ADMIN", true);
    }

    @Test
    void settingOnlyTheOldVariableToSuperAdminLeavesFailedSyncClosedAndSyncHealthOpen() throws IOException {
        SyncAdminAccess gate = gateFor(environmentWith(Map.of("FAILED_SYNC_ADMIN_ROLES", "SUPER_ADMIN")));

        assertFailedSync(gate, false, "SUPER_ADMIN", false);
        assertSyncHealth(gate, false, "SUPER_ADMIN", true);
    }

    @Test
    void theSyncHealthVariableOverridesOnlySyncHealth() throws IOException {
        StandardEnvironment env = environmentWith(
                Map.of("FAILED_SYNC_ADMIN_ROLES", "OPS_ADMIN", "SYNC_HEALTH_ADMIN_ROLES", "SUPPORT_LEAD"));

        assertEquals("OPS_ADMIN", env.getProperty("app.failed-sync.admin-roles"));
        assertEquals("SUPPORT_LEAD", env.getProperty("app.sync-health.admin-roles"));

        SyncAdminAccess gate = gateFor(env);
        assertFailedSync(gate, false, "OPS_ADMIN", true);
        assertFailedSync(gate, false, "SUPPORT_LEAD", false);
        assertFailedSync(gate, false, "SUPER_ADMIN", false);
        assertSyncHealth(gate, false, "SUPPORT_LEAD", true);
        assertSyncHealth(gate, false, "OPS_ADMIN", false);
    }
}
