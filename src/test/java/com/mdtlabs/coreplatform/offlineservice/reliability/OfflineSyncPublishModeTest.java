package com.mdtlabs.coreplatform.offlineservice.reliability;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/** The three publish modes and the direct-publish feature flag they are read from. */
class OfflineSyncPublishModeTest {

    @Test
    void reliabilityOffIsTheOriginalPublishWhateverTheFeatureFlagSays() {
        assertEquals(OfflineSyncPublishMode.ORIGINAL, OfflineSyncPublishMode.resolve(false, false));
        assertEquals(OfflineSyncPublishMode.ORIGINAL, OfflineSyncPublishMode.resolve(false, true));
    }

    @Test
    void reliabilityOnWithTheFeatureFlagOffKeepsTheExistingOutboxOnlyFlow() {
        assertEquals(OfflineSyncPublishMode.OUTBOX_ONLY, OfflineSyncPublishMode.resolve(true, false));
    }

    @Test
    void reliabilityOnWithTheFeatureFlagOnPublishesDirectlyWithTheOutboxAsFallback() {
        assertEquals(OfflineSyncPublishMode.DIRECT_WITH_OUTBOX_FALLBACK, OfflineSyncPublishMode.resolve(true, true));
    }

    @Test
    void theFeatureFlagIsOffUnlessConfigured() {
        assertEquals("${app.outbox.direct-publish.enabled:false}",
                OfflineSyncPublishMode.DIRECT_PUBLISH_ENABLED_PROPERTY);
    }

    @Test
    void eachModeDescribesItselfForTheStartupLog() {
        assertEquals(Constants.PUBLISH_MODE_ORIGINAL, OfflineSyncPublishMode.ORIGINAL.description());
        assertEquals(Constants.PUBLISH_MODE_DIRECT_WITH_OUTBOX_FALLBACK,
                OfflineSyncPublishMode.DIRECT_WITH_OUTBOX_FALLBACK.description());
        assertEquals(Constants.PUBLISH_MODE_OUTBOX_ONLY, OfflineSyncPublishMode.OUTBOX_ONLY.description());
    }
}
