package com.mdtlabs.coreplatform.offlineservice.reliability;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox.OfflineSyncOutboxRepository;

/**
 * States the UHIS-3190 feature flag and the resulting {@link OfflineSyncPublishMode} once at startup.
 * When the feature is off it also reports how many
 * outbox rows are PENDING, because those rows are not published until the feature is switched back on.
 *
 * <p>Read-only: it counts and logs, and never changes an outbox or offline_sync row. The count is
 * best-effort. In an environment whose outbox table does not exist yet it logs that and carries on, so
 * a disabled feature can never stop the service from starting. Neither payloads nor device ids are logged.
 */
@Component
public class RabbitMqReliabilityStartupLogger {

    private final RabbitMqReliabilityProperties properties;

    private final OfflineSyncOutboxRepository outboxRepository;

    private final boolean directPublishEnabled;

    public RabbitMqReliabilityStartupLogger(RabbitMqReliabilityProperties properties,
                                            OfflineSyncOutboxRepository outboxRepository,
                                            @Value(OfflineSyncPublishMode.DIRECT_PUBLISH_ENABLED_PROPERTY)
                                            boolean directPublishEnabled) {
        this.properties = properties;
        this.outboxRepository = outboxRepository;
        this.directPublishEnabled = directPublishEnabled;
    }

    @EventListener(ApplicationReadyEvent.class)
    void logFeatureState() {
        OfflineSyncPublishMode mode = OfflineSyncPublishMode.resolve(properties.isEnabled(), directPublishEnabled);
        Logger.logInfo(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX, Constants.LOG_PUBLISH_MODE,
                mode.description()));
        if (properties.isEnabled()) {
            Logger.logInfo(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX,
                    Constants.LOG_RELIABILITY_ENABLED));
            return;
        }
        Logger.logInfo(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX,
                Constants.LOG_RELIABILITY_DISABLED));
        logPendingRows();
    }

    private void logPendingRows() {
        try {
            long pending = outboxRepository.countByPublishStatus(Constants.OUTBOX_PENDING);
            if (pending > 0) {
                Logger.logWarn(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX, String.valueOf(pending),
                        Constants.LOG_RELIABILITY_PENDING_WAITING));
            } else {
                Logger.logInfo(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX,
                        Constants.LOG_RELIABILITY_PENDING_NONE));
            }
        } catch (RuntimeException e) {
            Logger.logWarn(StringUtil.concatString(Constants.LOG_RELIABILITY_PREFIX,
                    Constants.LOG_RELIABILITY_PENDING_UNKNOWN, e.getClass().getSimpleName()));
        }
    }
}
