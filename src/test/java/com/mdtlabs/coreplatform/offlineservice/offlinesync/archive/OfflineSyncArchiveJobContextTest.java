package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Migration;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Retention;

/**
 * Builds the job the way Spring does. The unit tests call {@code new}, so they cannot see a bean that Spring is
 * unable to create: with two constructors and no {@code @Autowired}, offline-service failed to start as soon as
 * {@code app.archive.enabled=true}.
 */
class OfflineSyncArchiveJobContextTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(OfflineSyncArchiveJob.class)
            .withBean(ArchiveStore.class, () -> mock(ArchiveStore.class));

    @Test
    void theJobIsCreatedWhenArchivingIsEnabled() {
        runner.withPropertyValues("app.archive.enabled=true").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(OfflineSyncArchiveJob.class);
        });
    }

    @Test
    void anEmptyMigrationDaysTurnsTheMigrationWindowOffAndTheLogWindowFollowsTheSuccessDays() {
        runner.withPropertyValues("app.archive.enabled=true", "app.archive.success-days=10",
                "app.archive.migration.success-days=", "app.archive.migration.device-ids=dev-1").run(context -> {
            Retention retention = context.getBean(OfflineSyncArchiveJob.class).retention();
            assertThat(retention.logSuccessBefore()).isEqualTo(retention.successBefore());
            assertThat(retention.migration().deviceIds()).isEmpty();
        });
    }

    @Test
    void theMigrationWindowIsOnWhenItsDaysAndDeviceIdsAreSet() {
        runner.withPropertyValues("app.archive.enabled=true", "app.archive.migration.success-days=7",
                "app.archive.migration.device-ids=Dev-1").run(context -> {
            Migration migration = context.getBean(OfflineSyncArchiveJob.class).retention().migration();
            assertThat(migration.deviceIds()).containsExactly("dev-1");
            assertThat(migration.types()).containsExactly("Assessment", "MemberAssessmentFollowUpMap",
                    "HouseholdMemberMap");
            assertThat(migration.appVersion()).isEqualTo("1.0.0");
        });
    }

    @Test
    void theJobIsNotCreatedWhenArchivingIsOffOrUnset() {
        runner.run(context -> assertThat(context).doesNotHaveBean(OfflineSyncArchiveJob.class));
        runner.withPropertyValues("app.archive.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(OfflineSyncArchiveJob.class));
    }
}
