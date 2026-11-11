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

    private static String query(String name, Class<?>... parameters) throws Exception {
        Method method = OfflineSyncRepository.class.getMethod(name, parameters);
        return method.getAnnotation(Query.class).value();
    }
}
