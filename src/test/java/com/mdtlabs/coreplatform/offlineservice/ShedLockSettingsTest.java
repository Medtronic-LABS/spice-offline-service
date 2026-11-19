package com.mdtlabs.coreplatform.offlineservice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Properties;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.PropertyPlaceholderHelper;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.scheduler.PreSyncScheduler;

import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Guards UHIS-3086: the pre-sync job has its own ShedLock times, they are valid durations, and every
 * placeholder used by the annotations exists in application.yml, so a typo cannot reach a deploy.
 */
class ShedLockSettingsTest {

    private static final PropertyPlaceholderHelper HELPER =
            new PropertyPlaceholderHelper("${", "}", ":", null, true);

    private static Properties yml;

    @BeforeAll
    static void loadYml() {
        YamlPropertiesFactoryBean factory = new YamlPropertiesFactoryBean();
        factory.setResources(new ClassPathResource("application.yml"));
        yml = factory.getObject();
        assertNotNull(yml);
    }

    /** Resolves a "${key}" placeholder through the yml and then through its own default, as Spring would. */
    private static String resolve(String placeholder) {
        String once = HELPER.replacePlaceholders(placeholder, yml::getProperty);
        return HELPER.replacePlaceholders(once, key -> null);
    }

    @Test
    void preSyncJobUsesItsOwnLockSettingsNotTheOutboundOnes() throws NoSuchMethodException {
        SchedulerLock lock = PreSyncScheduler.class.getMethod("generatePreSyncFiles")
                .getAnnotation(SchedulerLock.class);

        assertEquals("TaskScheduler_preSync", lock.name());
        assertEquals("${app.shedlock.presync.at-least}", lock.lockAtLeastFor());
        assertEquals("${app.shedlock.presync.at-most}", lock.lockAtMostFor());
    }

    @Test
    void preSyncDefaultsAreValidAndAtLeastIsFarBelowTheCronInterval() {
        Duration atLeast = Duration.parse(resolve("${app.shedlock.presync.at-least}"));
        Duration atMost = Duration.parse(resolve("${app.shedlock.presync.at-most}"));

        assertEquals(Duration.ofMinutes(5), atLeast);
        assertEquals(Duration.ofHours(6), atMost);
        assertTrue(atLeast.compareTo(atMost) < 0, "at-least must be shorter than at-most");
        // The bug: at-least of 24h on a 24h cron made the lock expire exactly when the next run fired.
        assertTrue(atLeast.compareTo(Duration.ofHours(1)) < 0, "at-least must stay far below the 24h cron interval");
    }

    @Test
    void startedLogShowsTheSameSettingsTheLockUses() throws NoSuchFieldException {
        org.springframework.beans.factory.annotation.Value atLeast = PreSyncScheduler.class
                .getDeclaredField("lockAtLeastFor").getAnnotation(org.springframework.beans.factory.annotation.Value.class);
        org.springframework.beans.factory.annotation.Value atMost = PreSyncScheduler.class
                .getDeclaredField("lockAtMostFor").getAnnotation(org.springframework.beans.factory.annotation.Value.class);

        // The logged values come from the same keys as the @SchedulerLock, so the log cannot disagree with it.
        assertEquals("${app.shedlock.presync.at-least}", atLeast.value());
        assertEquals("${app.shedlock.presync.at-most}", atMost.value());
    }

    @Test
    void globalDefaultLockTimeIsNoLongerTheOutboundStopValue() {
        EnableSchedulerLock enable = OfflineServiceMain.class.getAnnotation(EnableSchedulerLock.class);

        assertEquals("${app.shedlock.default-at-most}", enable.defaultLockAtMostFor());
        assertEquals(Duration.ofHours(6), Duration.parse(resolve("${app.shedlock.default-at-most}")));
    }

    @Test
    void preSyncCronIsStillTheExistingPropertyAndRunsInUtc() throws NoSuchMethodException {
        Scheduled scheduled = PreSyncScheduler.class.getMethod("generatePreSyncFiles")
                .getAnnotation(Scheduled.class);

        // Kept as it was, so a PRE_SYNC_CRON already in a ConfigMap keeps working.
        assertEquals("${scheduler.cron.pre-sync}", scheduled.cron());
        assertEquals("UTC", scheduled.zone());
        assertEquals("0 0 2 * * *", resolve("${scheduler.cron.pre-sync}"));
    }

    @Test
    void outboundSettingsAreStillThereForOtherUsers() {
        assertNotNull(yml.getProperty("app.shedlock.outbound.start"));
        assertNotNull(yml.getProperty("app.shedlock.outbound.stop"));
    }
}
