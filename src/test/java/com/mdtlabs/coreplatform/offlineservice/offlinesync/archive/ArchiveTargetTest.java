package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveTarget.Param;

class ArchiveTargetTest {

    private static long count(String text, char c) {
        return text.chars().filter(ch -> ch == c).count();
    }

    @Test
    void offlineSyncMovesSuccessOnTheSuccessWindowAndEveryOtherStatusOnTheNonSuccessWindow() {
        String rule = ArchiveTarget.OFFLINE_SYNC.eligible();

        assertTrue(rule.contains("o.status = 'Success' AND o.updated_at < ?"));
        assertTrue(rule.contains("o.status IS DISTINCT FROM 'Success' AND o.updated_at < ?"));
        assertFalse(rule.contains("'Failed'"));
    }

    @Test
    void offlineSyncKeepsAWholeRequestTogether() {
        String rule = ArchiveTarget.OFFLINE_SYNC.eligible();

        // A row waits while any other live row of its request is not yet old enough to move.
        assertTrue(rule.contains("s.request_id = o.request_id AND s.id <> o.id AND s.is_deleted = false"));
        assertTrue(rule.contains("AND NOT ((s.status = 'Success' AND s.updated_at < ?)"));
    }

    @Test
    void offlineSyncLeavesRowsThatAreSoftDeletedUnpartitionableOrAwaitingPublish() {
        String rule = ArchiveTarget.OFFLINE_SYNC.eligible();

        assertTrue(rule.contains("o.is_deleted = false"));
        assertTrue(rule.contains("o.created_at IS NOT NULL"));
        assertTrue(rule.contains("b.offline_sync_id = o.id AND b.publish_status = '" + Constants.OUTBOX_PENDING + "'"));
    }

    @Test
    void logKeepsTheNewestCreateRowPerUserAndIsNullSafeForOldRows() {
        String rule = ArchiveTarget.OFFLINE_SYNC_LOG.eligible();

        assertTrue(rule.contains("o.method_name IS DISTINCT FROM '" + Constants.CREATE_METHOD + "'"));
        assertTrue(rule.contains("o.created_by IS NULL"));
        assertTrue(rule.contains("o.id <> (SELECT max(n.id) FROM offline_sync_log n"));
        assertTrue(rule.contains("o.status = 'Success' AND o.created_at < ?"));
        assertTrue(rule.contains("o.status IS DISTINCT FROM 'Success' AND o.created_at < ?"));
    }

    @Test
    void candidatesArePickedByTheWindowAloneSoTheSelectStopsAtTheBatchSize() {
        for (ArchiveTarget target : ArchiveTarget.values()) {
            String select = target.selectCandidatesSql();

            assertTrue(select.contains(target.window()), target.name());
            assertTrue(target.eligible().startsWith(target.window() + "\n  AND "), target.name());
            assertFalse(select.contains("NOT EXISTS"), target.name());
            assertFalse(select.contains("max(n.id)"), target.name());
        }
    }

    @Test
    void migratedSuccessRowsOfTheMigrationTypesUseTheMigrationWindowOnlyWhenDeviceAndVersionBothMatch() {
        String rule = ArchiveTarget.OFFLINE_SYNC.eligible();

        for (String alias : List.of("o", "s")) {
            assertTrue(rule.contains("(" + alias + ".status = 'Success' AND " + alias + ".updated_at < ? AND "
                    + alias + ".type = ANY(?)"), alias);
            assertTrue(rule.contains("AND LOWER(TRIM(" + alias + ".device_id)) = ANY(?) AND " + alias
                    + ".app_version = ?)"), alias);
        }
    }

    @Test
    void logSuccessRowsUseTheLogWindow() {
        assertEquals(List.of(Param.LOG_SUCCESS, Param.NON_SUCCESS), ArchiveTarget.OFFLINE_SYNC_LOG.params());
        assertFalse(ArchiveTarget.OFFLINE_SYNC_LOG.eligible().contains("device_id"));
    }

    @Test
    void everyQuestionMarkInTheRuleHasAValue() {
        for (ArchiveTarget target : ArchiveTarget.values()) {
            assertEquals(count(target.eligible(), '?'), target.params().size(), target.name());
            assertEquals(count(target.window(), '?'), target.windowParams().size(), target.name());
        }
        List<Param> age = List.of(Param.SUCCESS, Param.MIGRATION_SUCCESS, Param.MIGRATION_TYPES,
                Param.MIGRATION_DEVICE_IDS, Param.MIGRATION_APP_VERSION, Param.NON_SUCCESS);
        assertEquals(age, ArchiveTarget.OFFLINE_SYNC.windowParams());
        assertEquals(Stream.concat(age.stream(), age.stream()).toList(), ArchiveTarget.OFFLINE_SYNC.params());
    }

    @Test
    void selectPagesByIdAndMoveIsOneStatementThatChecksTheRuleAgain() {
        for (ArchiveTarget target : ArchiveTarget.values()) {
            String select = target.selectCandidatesSql();
            String move = target.moveSql(List.of("id", "created_at"));

            assertTrue(select.contains("WHERE o.id > ? AND "));
            assertTrue(select.endsWith("ORDER BY o.id LIMIT ?"));
            assertTrue(move.startsWith("WITH moved AS (DELETE FROM " + target.table() + " o WHERE o.id = ANY(?) AND "));
            assertTrue(move.contains("RETURNING o.*) INSERT INTO " + target.archiveTable() + " (id, created_at) "
                    + "SELECT id, created_at FROM moved"));
            // The rule is inside the DELETE, so a row that changed since it was picked is left alone.
            assertTrue(move.contains(target.eligible().trim()));
        }
    }

    @Test
    void dryRunCountsByStatusWithoutChangingAnything() {
        String sql = ArchiveTarget.OFFLINE_SYNC.countEligibleSql();

        assertTrue(sql.startsWith("SELECT o.status, count(*) FROM offline_sync o WHERE "));
        assertTrue(sql.endsWith("GROUP BY o.status"));
        assertFalse(sql.contains("DELETE"));
    }
}
