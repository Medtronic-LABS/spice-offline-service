package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.Date;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Query;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

class OfflineSyncRepositoryTest {

    @Test
    void claimedTxnIdQueryIncludesDeletedRowsLikeTheUniqueIndex() throws Exception {
        // idx_offline_sync_txn_id_unique has no is_deleted predicate; filtering deleted rows out here would let
        // the single ingest transaction collide on every attempt instead of dropping the claimed txnId.
        String claimed = query("findClaimedTxnIds", List.class);
        assertTrue(claimed.contains("offlineSync.txnId in :txnIds"));
        assertFalse(claimed.contains("isDeleted"));
        String existing = query("findExistingTxnIds", List.class);
        assertTrue(existing.contains("offlineSync.isDeleted = false"));
    }

    @Test
    void stuckQueryIgnoresPendingOutboxAndBoundsRecoveries() throws Exception {
        String sql = query("findStuckQueueable", List.class, Date.class, int.class, boolean.class, boolean.class, List.class,
                Pageable.class);
        assertTrue(sql.contains("status = '" + Constants.IN_PROGRESS + "'"));
        assertTrue(sql.contains("publish_status = '" + Constants.OUTBOX_PENDING + "'"));
        assertFalse(sql.contains(":status"));
        assertFalse(sql.contains(":pending"));
        assertTrue(sql.contains(":maxRecoveries"));
        assertTrue(sql.contains("BETWEEN 1 AND (:maxRecoveries - 1)"));
        assertTrue(sql.contains("processing_started_at"));
        assertFalse(sql.contains("fhir_id IS NULL"));
        // UHIS-3069: both sweeper queries select one lane, decided by the row's own device_id.
        assertTrue(sql.contains("LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)"));
        assertTrue(sql.contains("= :migrationLane"));
        assertTrue(sql.contains(":hasMigrationDevices"));
        String exhausted = query("findExhaustedQueueable", List.class, Date.class, int.class, boolean.class, boolean.class,
                List.class, Pageable.class);
        assertTrue(exhausted.contains("status = '" + Constants.IN_PROGRESS + "'"));
        assertTrue(exhausted.contains("publish_status = '" + Constants.OUTBOX_PENDING + "'"));
        assertTrue(exhausted.contains(" >= :maxRecoveries"));
        assertTrue(exhausted.contains("LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)"));
        assertTrue(exhausted.contains("= :migrationLane"));
        assertFalse(exhausted.contains(":status"));
        String nonQueueable = query("findStuckNonQueueableIds", List.class, Date.class, Pageable.class);
        assertTrue(nonQueueable.contains("fhir_id IS NULL"));
        assertTrue(OfflineSyncRepository.FAILED_SUMMARY_PREDICATE.contains("o.status = :failed"));
        assertFalse(OfflineSyncRepository.FAILED_SUMMARY_PREDICATE.contains("errorMessage"));
    }

    @Test
    void noOutboxStuckQuerySelectsOnlyRecentIdleRowsWithoutAnyOutboxEntryInOneLane() throws Exception {
        Method method = OfflineSyncRepository.class.getMethod("findStuckQueueableWithoutOutbox", List.class, Date.class,
                Date.class, boolean.class, boolean.class, List.class, Pageable.class);
        String sql = method.getAnnotation(Query.class).value();
        // Sonar S107: at most 7 parameters, Pageable included.
        assertTrue(method.getParameterCount() <= 7);
        assertTrue(sql.contains("status = '" + Constants.IN_PROGRESS + "'"));
        assertTrue(sql.contains("o.is_deleted = false"));
        assertTrue(sql.contains("o.type IN (:types)"));
        assertTrue(sql.contains("(o.updated_at IS NULL OR o.updated_at < :cutoff)"));
        assertTrue(sql.contains("(o.processing_started_at IS NULL OR o.processing_started_at < :cutoff)"));
        // The age limit: an old row that predates the outbox is never selected.
        assertTrue(sql.contains("o.created_at >= :createdAfter"));
        // No outbox row of any status, which also rules out a pending one.
        assertTrue(sql.contains("NOT EXISTS (SELECT 1 FROM offline_sync_outbox x WHERE x.offline_sync_id = o.id)"));
        assertFalse(sql.contains("publish_status"));
        // Same lane rule as the other sweeper queries.
        assertTrue(sql.contains("LOWER(TRIM(o.device_id)) IN (:migrationDeviceIds)"));
        assertTrue(sql.contains("= :migrationLane"));
        assertTrue(sql.contains(":hasMigrationDevices"));
        assertFalse(sql.contains(":status"));
    }

    @Test
    void theOriginalStuckQueryIsUnchangedAndStillNeedsOutboxHistory() throws Exception {
        String sql = query("findStuckQueueable", List.class, Date.class, int.class, boolean.class, boolean.class,
                List.class, Pageable.class);
        assertTrue(sql.contains("BETWEEN 1 AND (:maxRecoveries - 1)"));
        assertFalse(sql.contains("created_at"));
        assertFalse(sql.contains(":createdAfter"));
    }

    @Test
    void hhDataLookupIgnoresRequestDataIdAndRequiresFhirId() {
        String sql = OfflineSyncRepository.GET_HH_DATA_BY_REFERENCE_IDS;
        // UHIS-3190 stores the generated FHIR id in request_data.id, so that field must not gate the lookup.
        assertFalse(sql.contains("request_data -> 'id'"));
        assertFalse(sql.contains("CAST('null' AS jsonb)"));
        // Member, household-input and household-member lookups each return fhir_id, so a newer row without
        // one must not be picked over an older row that has it.
        for (String alias : List.of("m", "h", "hh")) {
            assertTrue(sql.contains(" AND " + alias + ".fhir_id IS NOT NULL"), alias);
        }
        assertTrue(sql.contains("is_deleted = false"));
    }

    @Test
    void countFilteredResolvesUserFromMapRowsAfterExistingPaths() {
        String sql = OfflineSyncRepository.GET_IN_PROGRESS_COUNT_FILTERED;
        String top = "request_data -> 'provenance' ->> 'spiceUserId'";
        String encounter = "request_data -> 'encounter' -> 'provenance' ->> 'spiceUserId'";
        String members = "request_data -> 'householdMembers' -> 0 -> 'provenance' ->> 'spiceUserId'";
        String assessments = "request_data -> 'assessments' -> 0 -> 'encounter' -> 'provenance' ->> 'spiceUserId'";
        String followUps = "request_data -> 'followUps' -> 0 -> 'provenance' ->> 'spiceUserId'";
        // COALESCE precedence: the two original paths first, then the map-row fallbacks.
        assertTrue(sql.indexOf(top) < sql.indexOf(encounter));
        assertTrue(sql.indexOf(encounter) < sql.indexOf(members));
        assertTrue(sql.indexOf(members) < sql.indexOf(assessments));
        assertTrue(sql.indexOf(assessments) < sql.indexOf(followUps));
        // Every other filter is still present.
        for (String predicate : List.of("is_deleted = false", "status = :status", "type = :type",
                "request_data ->> 'assessmentType' = :assessmentType", "COALESCE(:spiceUserIds) IS NULL",
                "IN (:spiceUserIds)", "device_id = :deviceId")) {
            assertTrue(sql.contains(predicate), predicate);
        }
    }

    private static String query(String name, Class<?>... parameters) throws Exception {
        Method method = OfflineSyncRepository.class.getMethod(name, parameters);
        return method.getAnnotation(Query.class).value();
    }
}
