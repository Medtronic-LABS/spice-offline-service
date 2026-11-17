package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.Date;

import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;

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

    @Test
    void nestedClaimIsOneConditionalStatementThatReclaimsAFailedChildOrAnUnleasedInProgressChild() {
        String sql = OfflineSyncProcessingClaim.CLAIM_NESTED_SQL;
        assertTrue(sql.contains("FOR UPDATE"));
        assertTrue(sql.contains("AND (status = ?"));
        assertTrue(sql.contains("OR (status = ?"));
        assertTrue(sql.contains("processing_started_at IS NULL"));
        assertTrue(sql.contains("interval '1 minute'"));
        assertTrue(sql.contains("SET status = ?"));
        assertTrue(sql.contains("RETURNING target.processing_started_at, previous.processing_started_at"));
        assertFalse(sql.contains("'" + Constants.FAILED + "'"));
        assertFalse(sql.contains("'" + Constants.IN_PROGRESS + "'"));
    }

    @Test
    void nestedRenewalProvesOwnershipByTheTimestampAloneSoAFinishedChildIsNotReportedLost() {
        assertTrue(OfflineSyncProcessingClaim.RENEW_NESTED_SQL.contains("processing_started_at = ?"));
        assertFalse(OfflineSyncProcessingClaim.RENEW_NESTED_SQL.contains("status"));
    }

    @Test
    void endingANestedClaimThisThreadDoesNotHoldIsANoOp() {
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        OfflineSyncProcessingClaim claim = new OfflineSyncProcessingClaim(new ProcessingClaimState(), transactionManager);

        assertEquals(0, claim.endNested(5L, true));
        verifyNoInteractions(transactionManager);
    }

    @Test
    void endingAFinishedNestedClaimStopsTrackingItWithoutTouchingTheDatabase() {
        ProcessingClaimState state = new ProcessingClaimState();
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        OfflineSyncProcessingClaim claim = new OfflineSyncProcessingClaim(state, transactionManager);
        ProcessingClaimState.ActiveClaim held = state.holdNested(7L, new Date());

        assertEquals(0, claim.endNested(7L, false));

        assertTrue(held.closed);
        assertNull(state.nested(7L));
        verifyNoInteractions(transactionManager);
    }

    @Test
    void aLostNestedClaimIsNotClearedSinceTheLeaseNowBelongsToSomeoneElse() {
        ProcessingClaimState state = new ProcessingClaimState();
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        OfflineSyncProcessingClaim claim = new OfflineSyncProcessingClaim(state, transactionManager);
        state.holdNested(8L, new Date()).lost = true;

        assertEquals(0, claim.endNested(8L, true));

        assertNull(state.nested(8L));
        verifyNoInteractions(transactionManager);
    }
}
