package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

class OfflineSyncProcessingClaimTest {

    @Test
    void defaultsLeaveTheLeaseShorterThanTheSweeperAndTheRenewalShorterThanTheLease() {
        OfflineSyncProcessingClaim.validateThresholds(OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES,
                OfflineSyncProcessingClaim.DEFAULT_RENEW_SECONDS,
                OfflineSyncProcessingClaim.DEFAULT_SWEEPER_STUCK_MINUTES);
        assertTrue(OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES
                < OfflineSyncProcessingClaim.DEFAULT_SWEEPER_STUCK_MINUTES);
        assertTrue(OfflineSyncProcessingClaim.DEFAULT_RENEW_SECONDS
                < OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES * 60L);
    }

    @Test
    void leaseThatMeetsTheSweeperThresholdIsRejected() {
        assertThrows(IllegalStateException.class, () -> OfflineSyncProcessingClaim.validateThresholds(
                OfflineSyncProcessingClaim.DEFAULT_SWEEPER_STUCK_MINUTES,
                OfflineSyncProcessingClaim.DEFAULT_RENEW_SECONDS,
                OfflineSyncProcessingClaim.DEFAULT_SWEEPER_STUCK_MINUTES));
    }

    @Test
    void renewalThatOutlastsTheLeaseIsRejected() {
        assertThrows(IllegalStateException.class, () -> OfflineSyncProcessingClaim.validateThresholds(
                OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES,
                OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES * 60,
                OfflineSyncProcessingClaim.DEFAULT_SWEEPER_STUCK_MINUTES));
    }

    @Test
    void claimSqlTakesAnExpiredLeaseAndBindsTheDuration() {
        assertTrue(OfflineSyncProcessingClaim.CLAIM_SQL.contains("processing_started_at IS NULL"));
        assertTrue(OfflineSyncProcessingClaim.CLAIM_SQL.contains("interval '1 minute'"));
        assertTrue(OfflineSyncProcessingClaim.CLAIM_SQL.contains("FOR UPDATE"));
        assertFalse(OfflineSyncProcessingClaim.CLAIM_SQL.contains("fhir_id IS NULL"));
        assertFalse(OfflineSyncProcessingClaim.CLAIM_SQL.contains(String.valueOf(
                OfflineSyncProcessingClaim.DEFAULT_LEASE_MINUTES)));
    }

    @Test
    void clearAndRenewKeepTheInProgressStatusAndTheOwnedTimestamp() {
        assertTrue(OfflineSyncProcessingClaim.CLEAR_SQL.contains("processing_started_at = NULL"));
        assertTrue(OfflineSyncProcessingClaim.RENEW_SQL.contains("processing_started_at = ?"));
        assertTrue(ProcessingClaimState.LOCK_SQL.contains("FOR UPDATE"));
        assertTrue(OfflineSyncProcessingClaim.CLEAR_SQL.contains("status = ?"));
        assertFalse(OfflineSyncProcessingClaim.CLAIM_SQL.contains("'" + Constants.IN_PROGRESS + "'"));
    }
}
