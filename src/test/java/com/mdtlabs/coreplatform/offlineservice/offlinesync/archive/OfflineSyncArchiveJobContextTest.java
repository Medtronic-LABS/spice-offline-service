package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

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
    void theJobIsNotCreatedWhenArchivingIsOffOrUnset() {
        runner.run(context -> assertThat(context).doesNotHaveBean(OfflineSyncArchiveJob.class));
        runner.withPropertyValues("app.archive.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(OfflineSyncArchiveJob.class));
    }
}
