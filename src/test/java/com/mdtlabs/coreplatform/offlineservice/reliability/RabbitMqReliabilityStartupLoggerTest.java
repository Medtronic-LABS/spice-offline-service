package com.mdtlabs.coreplatform.offlineservice.reliability;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxRepository;

class RabbitMqReliabilityStartupLoggerTest {

    private final OfflineSyncOutboxRepository repository = mock(OfflineSyncOutboxRepository.class);

    private RabbitMqReliabilityStartupLogger logger(boolean enabled) {
        return logger(enabled, false);
    }

    private RabbitMqReliabilityStartupLogger logger(boolean enabled, boolean directPublishEnabled) {
        RabbitMqReliabilityProperties properties = new RabbitMqReliabilityProperties();
        properties.setEnabled(enabled);
        return new RabbitMqReliabilityStartupLogger(properties, repository, directPublishEnabled);
    }

    @Test
    void enabledWithTheDirectPublishFeatureNamesTheDirectWithOutboxFallbackMode() {
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(true, true).logFeatureState();

            log.verify(() -> Logger.logInfo(Constants.LOG_RELIABILITY_PREFIX + Constants.LOG_PUBLISH_MODE
                    + Constants.PUBLISH_MODE_DIRECT_WITH_OUTBOX_FALLBACK));
        }
    }

    @Test
    void enabledWithTheDirectPublishFeatureOffNamesTheOutboxOnlyMode() {
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(true, false).logFeatureState();

            log.verify(() -> Logger.logInfo(Constants.LOG_RELIABILITY_PREFIX + Constants.LOG_PUBLISH_MODE
                    + Constants.PUBLISH_MODE_OUTBOX_ONLY));
        }
    }

    @Test
    void disabledNamesTheOriginalModeEvenWithTheDirectPublishFeatureOn() {
        when(repository.countByPublishStatus(Constants.OUTBOX_PENDING)).thenReturn(0L);
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(false, true).logFeatureState();

            log.verify(() -> Logger.logInfo(Constants.LOG_RELIABILITY_PREFIX + Constants.LOG_PUBLISH_MODE
                    + Constants.PUBLISH_MODE_ORIGINAL));
        }
    }

    @Test
    void enabledStatesItAndDoesNotTouchTheOutbox() {
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(true).logFeatureState();

            log.verify(() -> Logger.logInfo(argThat((String m) -> m.contains("[UHIS-3190]") && m.contains("ENABLED"))));
            verifyNoInteractions(repository);
        }
    }

    @Test
    void disabledStatesLegacyPublishingAndWarnsHowManyRowsAreWaiting() {
        when(repository.countByPublishStatus(Constants.OUTBOX_PENDING)).thenReturn(7L);
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(false).logFeatureState();

            log.verify(() -> Logger.logInfo(argThat((String m) -> m.contains("DISABLED - using legacy publishing"))));
            log.verify(() -> Logger.logWarn(argThat((String m) -> m.contains("7 outbox rows are PENDING"))));
            // Read-only: it counts and nothing else; no row is deleted, updated or published.
            verify(repository).countByPublishStatus(Constants.OUTBOX_PENDING);
            verifyNoMoreInteractions(repository);
        }
    }

    @Test
    void disabledWithNothingWaitingSaysSo() {
        when(repository.countByPublishStatus(Constants.OUTBOX_PENDING)).thenReturn(0L);
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(false).logFeatureState();

            log.verify(() -> Logger.logInfo(argThat((String m) -> m.contains("No PENDING outbox rows"))));
            log.verify(() -> Logger.logWarn(ArgumentMatchers.<String>any()), never());
        }
    }

    @Test
    void disabledNeverStopsStartupWhenTheOutboxTableIsMissing() {
        when(repository.countByPublishStatus(Constants.OUTBOX_PENDING)).thenThrow(new IllegalStateException("no table"));
        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            logger(false).logFeatureState();

            log.verify(() -> Logger.logWarn(argThat((String m) -> m.contains("could not be counted"))));
        }
    }
}
