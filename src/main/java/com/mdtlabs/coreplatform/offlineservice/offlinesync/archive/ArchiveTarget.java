package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.util.List;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * A live table and the archive table its old rows move to, with the rule that says which rows may move.
 * <p>
 * The rule is a SQL fragment with {@code ?} markers for the two cut-off times. {@link #cutoffOrder} lists, in
 * order, which cut-off each marker takes, so the same fragment is used to pick candidates and again inside the
 * move statement (a row that changed in between is then left alone).
 * </p>
 */
public enum ArchiveTarget {

    /**
     * Success rows not updated for the success window, and rows in any other status (Failed, InProgress,
     * Pending) not updated for the non-success window, which matches the Failed Sync screen's longest look-back.
     * A row only moves when every other live row of its request is also old enough to move, so a failed row that
     * is waiting for a retry never loses its parent map row. Rows with a pending outbox message, soft-deleted
     * rows and rows without a created_at (it is the partition key) are left alone. IS DISTINCT FROM puts a NULL
     * status in the non-success window instead of never moving it.
     */
    OFFLINE_SYNC("offline_sync", "offline_sync_archive", """
            o.is_deleted = false
              AND o.created_at IS NOT NULL
              AND ((o.status = '%1$s' AND o.updated_at < ?) OR (o.status IS DISTINCT FROM '%1$s' AND o.updated_at < ?))
              AND NOT EXISTS (SELECT 1 FROM offline_sync_outbox b
                              WHERE b.offline_sync_id = o.id AND b.publish_status = '%2$s')
              AND NOT EXISTS (SELECT 1 FROM offline_sync s
                              WHERE s.request_id = o.request_id AND s.id <> o.id AND s.is_deleted = false
                                AND NOT ((s.status = '%1$s' AND s.updated_at < ?)
                                      OR (s.status IS DISTINCT FROM '%1$s' AND s.updated_at < ?)))
            """.formatted(Constants.SUCCESS, Constants.OUTBOX_PENDING),
            List.of(Cutoff.SUCCESS, Cutoff.NON_SUCCESS, Cutoff.SUCCESS, Cutoff.NON_SUCCESS)),

    /**
     * Success log rows older than the success window, rows in any other status older than the non-success
     * window, except the newest "create" row of each user, which {@code fetchUserOfflineSyncDetails} reads to
     * show the user's last sync, however old it is. The test is written with IS DISTINCT FROM so a row whose
     * method_name is NULL (every row from before that column existed) is not skipped: NOT (NULL AND ...) would be
     * NULL, not true.
     */
    OFFLINE_SYNC_LOG("offline_sync_log", "offline_sync_log_archive", """
            o.created_at IS NOT NULL
              AND ((o.status = '%1$s' AND o.created_at < ?) OR (o.status IS DISTINCT FROM '%1$s' AND o.created_at < ?))
              AND (o.method_name IS DISTINCT FROM '%2$s' OR o.created_by IS NULL
                   OR o.id <> (SELECT max(n.id) FROM offline_sync_log n
                               WHERE n.method_name = o.method_name AND n.created_by = o.created_by))
            """.formatted(Constants.SUCCESS, Constants.CREATE_METHOD),
            List.of(Cutoff.SUCCESS, Cutoff.NON_SUCCESS));

    /** Which cut-off time a {@code ?} marker in the rule takes. */
    public enum Cutoff { SUCCESS, NON_SUCCESS }

    private final String table;
    private final String archiveTable;
    private final String eligible;
    private final List<Cutoff> cutoffOrder;

    ArchiveTarget(String table, String archiveTable, String eligible, List<Cutoff> cutoffOrder) {
        this.table = table;
        this.archiveTable = archiveTable;
        this.eligible = eligible;
        this.cutoffOrder = cutoffOrder;
    }

    public String table() {
        return table;
    }

    public String archiveTable() {
        return archiveTable;
    }

    /** The rule, written against the alias {@code o}. */
    public String eligible() {
        return eligible;
    }

    public List<Cutoff> cutoffOrder() {
        return cutoffOrder;
    }

    /** Next batch of rows that may move, oldest id first, after {@code id > ?}. */
    public String selectCandidatesSql() {
        return "SELECT o.id, o.created_at FROM " + table + " o WHERE o.id > ? AND " + eligible
                + " ORDER BY o.id LIMIT ?";
    }

    /**
     * Moves the given rows in one statement, so a row is never lost or copied twice. The rule is checked again
     * here, against the rows as they are now.
     *
     * @param columns the columns copied, the same on both tables
     */
    public String moveSql(List<String> columns) {
        String names = String.join(", ", columns);
        return "WITH moved AS (DELETE FROM " + table + " o WHERE o.id = ANY(?) AND " + eligible
                + " RETURNING o.*) INSERT INTO " + archiveTable + " (" + names + ") SELECT " + names + " FROM moved";
    }

    /** Dry run: how many rows would move, by status. */
    public String countEligibleSql() {
        return "SELECT o.status, count(*) FROM " + table + " o WHERE " + eligible + " GROUP BY o.status";
    }
}
