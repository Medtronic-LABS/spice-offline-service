package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Properties;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.PropertyPlaceholderHelper;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Guards the archive job's settings: the job is off by default, runs daily in UTC with its own lock times, and
 * every key it reads exists in application.yml with the value the job assumes.
 */
class ArchiveSettingsTest {

    private static final PropertyPlaceholderHelper HELPER = new PropertyPlaceholderHelper("${", "}", ":", null, true);

    private static Properties yml;

    @BeforeAll
    static void loadYml() {
        YamlPropertiesFactoryBean factory = new YamlPropertiesFactoryBean();
        factory.setResources(new ClassPathResource("application.yml"));
        yml = factory.getObject();
        assertNotNull(yml);
    }

    private static String resolve(String key) {
        String once = HELPER.replacePlaceholders(yml.getProperty(key), yml::getProperty);
        return HELPER.replacePlaceholders(once, k -> null);
    }

    @Test
    void theJobAndItsStoreAreOffUnlessEnabled() {
        for (Class<?> type : new Class<?>[] {OfflineSyncArchiveJob.class, JdbcArchiveStore.class}) {
            ConditionalOnProperty condition = type.getAnnotation(ConditionalOnProperty.class);
            assertEquals("app.archive.enabled", condition.name()[0]);
            assertEquals("true", condition.havingValue());
        }
        assertEquals("false", resolve("app.archive.enabled"));
    }

    @Test
    void runsOnceADayInUtcWithItsOwnLock() throws NoSuchMethodException {
        Scheduled scheduled = OfflineSyncArchiveJob.class.getMethod("archive").getAnnotation(Scheduled.class);
        SchedulerLock lock = OfflineSyncArchiveJob.class.getMethod("archive").getAnnotation(SchedulerLock.class);

        assertEquals("UTC", scheduled.zone());
        // 22:00 UTC is 03:30 IST: the night, not the working day.
        assertEquals("0 0 22 * * *", resolve("scheduler.cron.archive"));
        assertTrue(scheduled.cron().startsWith("${scheduler.cron.archive"));
        assertEquals("TaskScheduler_offlineSyncArchive", lock.name());
        assertTrue(lock.lockAtLeastFor().contains("app.shedlock.archive.at-least"));
        assertTrue(lock.lockAtMostFor().contains("app.shedlock.archive.at-most"));
        assertEquals(Duration.ofMinutes(5), Duration.parse(resolve("app.shedlock.archive.at-least")));
        assertEquals(Duration.ofHours(3), Duration.parse(resolve("app.shedlock.archive.at-most")));
    }

    @Test
    void retentionAndBatchDefaultsMatchTheTicket() {
        assertEquals("30", resolve("app.archive.success-days"));
        assertEquals("90", resolve("app.archive.non-success-days"));
        assertEquals("5000", resolve("app.archive.batch-size"));
        assertEquals("100", resolve("app.archive.max-batches"));
        assertEquals("200", resolve("app.archive.pause-ms"));
        assertEquals("false", resolve("app.archive.dry-run"));
    }

    @Test
    void theShorterWindowsAreOffByDefault() {
        assertEquals("30", resolve("app.archive.log-success-days"));
        assertEquals("", resolve("app.archive.migration.success-days"));
        assertEquals("Assessment,MemberAssessmentFollowUpMap,HouseholdMemberMap", resolve("app.archive.migration.types"));
        assertEquals("1.0.0", resolve("app.archive.migration.app-version"));
        assertTrue(yml.getProperty("app.archive.migration.device-ids").contains("${MIGRATION_DEVICE_IDS:}"));
    }
}
