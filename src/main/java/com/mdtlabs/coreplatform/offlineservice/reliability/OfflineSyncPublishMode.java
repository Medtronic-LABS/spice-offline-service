package com.mdtlabs.coreplatform.offlineservice.reliability;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * How a newly ingested offline sync row reaches RabbitMQ. Resolved from the UHIS-3190 flag
 * ({@code uhis.rabbitmq.reliability.enabled}) and the direct-publish feature flag
 * ({@code app.outbox.direct-publish.enabled}, off by default). With the feature flag off every path is
 * exactly what it was before the feature existed:
 *
 * <table>
 * <caption>Publish modes</caption>
 * <tr><th>reliability</th><th>direct-publish.enabled</th><th>mode</th></tr>
 * <tr><td>false</td><td>any</td><td>{@link #ORIGINAL}</td></tr>
 * <tr><td>true</td><td>false</td><td>{@link #OUTBOX_ONLY}</td></tr>
 * <tr><td>true</td><td>true</td><td>{@link #DIRECT_WITH_OUTBOX_FALLBACK}</td></tr>
 * </table>
 *
 * Only the ingest path depends on the mode. Consumer retries, admin retries and sweeper recoveries go
 * through the outbox whenever the flag is on.
 */
public enum OfflineSyncPublishMode {

    /** The pre-UHIS-3190 fire-and-forget publish. No outbox row is written. */
    ORIGINAL(Constants.PUBLISH_MODE_ORIGINAL),

    /** Save and commit, publish directly with a publisher confirm, write an outbox row only when that fails. */
    DIRECT_WITH_OUTBOX_FALLBACK(Constants.PUBLISH_MODE_DIRECT_WITH_OUTBOX_FALLBACK),

    /** Every row gets an outbox row in its ingest transaction; the outbox publisher sends it. */
    OUTBOX_ONLY(Constants.PUBLISH_MODE_OUTBOX_ONLY);

    /**
     * The one placeholder for the direct-publish feature flag, {@code app.outbox.direct-publish.enabled},
     * shared by every {@code @Value} that reads it so the key and its default (off) are written once.
     */
    public static final String DIRECT_PUBLISH_ENABLED_PROPERTY = "${app.outbox.direct-publish.enabled:false}";

    private final String description;

    OfflineSyncPublishMode(String description) {
        this.description = description;
    }

    /**
     * @param reliabilityEnabled   - the UHIS-3190 flag, and for the service also whether the outbox bean exists
     * @param directPublishEnabled - the direct-publish feature flag, {@code app.outbox.direct-publish.enabled}
     */
    public static OfflineSyncPublishMode resolve(boolean reliabilityEnabled, boolean directPublishEnabled) {
        if (!reliabilityEnabled) {
            return ORIGINAL;
        }
        return directPublishEnabled ? DIRECT_WITH_OUTBOX_FALLBACK : OUTBOX_ONLY;
    }

    /** The startup-log text for this mode. */
    public String description() {
        return description;
    }
}
