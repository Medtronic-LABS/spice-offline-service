package com.mdtlabs.coreplatform.offlineservice;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * The public gateway and the open-URI list must not serve outbox metrics.
 *
 * <p>The gateway and open-URI checks read files owned by user-service. They run in the multi-service
 * workspace, where that directory is a sibling, and are skipped when this service is built from its
 * own repository (CI), where those files do not exist.
 */
class ActuatorExposureTest {

    private static final String NGINX_CONF = "user-service/nginx.conf";

    private static final String OPEN_URIS_MIGRATION =
            "user-service/user-service/src/main/resources/db/migration/V2026_06_06_001__ADD_ACTUATOR_OPEN_URIS.sql";

    @Test
    void applicationExposesHealthInfoAndPrometheusOnly() throws Exception {
        String yaml = Files.readString(Path.of("src/main/resources/application.yml"));
        int management = yaml.indexOf("management:");
        String exposure = yaml.substring(management);
        int include = exposure.indexOf("include:");
        String line = exposure.substring(include, exposure.indexOf('\n', include));
        assertTrue(line.contains("health"));
        assertTrue(line.contains("info"));
        assertTrue(line.contains("prometheus"));
        assertFalse(line.contains("metrics"));
    }

    @Test
    void gatewayDoesNotRouteMetricsOrPrometheus() throws Exception {
        String nginx = Files.readString(workspaceFile(NGINX_CONF));
        int metrics = nginx.indexOf("location ^~ /offline-service/actuator/metrics");
        int prometheus = nginx.indexOf("location ^~ /offline-service/actuator/prometheus");
        int proxy = nginx.indexOf("location /offline-service/");
        assertTrue(metrics >= 0);
        assertTrue(prometheus >= 0);
        assertTrue(metrics < proxy);
        assertTrue(prometheus < proxy);
        assertTrue(nginx.substring(metrics, prometheus).contains("return 404"));
        assertTrue(nginx.substring(prometheus, proxy).contains("return 404"));
    }

    @Test
    void openUrisDoNotIncludeMetricsOrPrometheus() throws Exception {
        String migration = Files.readString(workspaceFile(OPEN_URIS_MIGRATION));
        assertTrue(migration.contains("'/actuator/health'"));
        assertTrue(migration.contains("'/actuator/info'"));
        assertFalse(migration.contains("prometheus"));
        assertFalse(migration.contains("metrics"));
    }

    private static Path workspaceFile(String relative) {
        Path direct = Path.of(relative);
        if (Files.exists(direct)) {
            return direct;
        }
        Path sibling = Path.of("..").resolve(relative).normalize();
        Assumptions.assumeTrue(Files.exists(sibling), "Not in the multi-service workspace: " + relative);
        return sibling;
    }
}
