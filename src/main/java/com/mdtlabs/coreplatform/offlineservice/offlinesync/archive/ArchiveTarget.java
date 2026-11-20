package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.util.List;
import java.util.stream.Stream;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * A live table and the archive table its old rows move to, with the rule that says which rows may move.
 * <p>
 * The rule has two SQL fragments with {@code ?} markers for the two cut-off times: the window (age and status,
 * checked row by row) and the guards (checks against other rows). Candidates are picked by the window alone, so
 * the select walks the id index and stops at the batch size. With the guards in it, the planner misjudged how
 * many rows pass and scanned the whole table for every batch. The move statement checks the whole rule against
 * the rows as they are now, so a candidate that a guard holds back, or that changed in between, is left alone.
 * {@link #windowCutoffOrder} and {@link #cutoffOrder} list, in order, which cut-off each marker takes.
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
            """.formatted(Constants.SUCCESS), """
            NOT EXISTS (SELECT 1 FROM offline_sync_outbox b
                        WHERE b.offline_sync_id = o.id AND b.publish_status = '%2$s')
              AND NOT EXISTS (SELECT 1 FROM offline_sync s
                              WHERE s.request_id = o.request_id AND s.id <> o.id AND s.is_deleted = false
                                AND NOT ((s.status = '%1$s' AND s.updated_at < ?)
                                      OR (s.status IS DISTINCT FROM '%1$s' AND s.updated_at < ?)))
            """.formatted(Constants.SUCCESS, Constants.OUTBOX_PENDING),
            List.of(Cutoff.SUCCESS, Cutoff.NON_SUCCESS)),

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
            """.formatted(Constants.SUCCESS), """
            (o.method_name IS DISTINCT FROM '%1$s' OR o.created_by IS NULL
               OR o.id <> (SELECT max(n.id) FROM offline_sync_log n
                           WHERE n.method_name = o.method_name AND n.created_by = o.created_by))
            """.formatted(Constants.CREATE_METHOD),
            List.of());

    /** Which cut-off time a {@code ?} marker in the rule takes. */
    public enum Cutoff { SUCCESS, NON_SUCCESS }

    private final String table;
    private final String archiveTable;
    private final String window;
    private final String eligible;
    private final List<Cutoff> windowCutoffOrder;
    private final List<Cutoff> cutoffOrder;

    /**
     * @param window       age and status checks; its two markers take the success then the non-success cut-off
     * @param guards       checks against other rows, applied by the move only
     * @param guardCutoffs the cut-off each marker in {@code guards} takes, in order
     */
    ArchiveTarget(String table, String archiveTable, String window, String guards, List<Cutoff> guardCutoffs) {
        this.table = table;
        this.archiveTable = archiveTable;
        this.window = window.strip();
        this.eligible = this.window + "\n  AND " + guards.strip();
        this.windowCutoffOrder = List.of(Cutoff.SUCCESS, Cutoff.NON_SUCCESS);
        this.cutoffOrder = Stream.concat(windowCutoffOrder.stream(), guardCutoffs.stream()).toList();
    }

    public String table() {
        return table;
    }

    public String archiveTable() {
        return archiveTable;
    }

    /** The age and status part of the rule, written against the alias {@code o}. */
    public String window() {
        return window;
    }

    /** The whole rule, window and guards, written against the alias {@code o}. */
    public String eligible() {
        return eligible;
    }

    /** The cut-off of each marker in {@link #window}. */
    public List<Cutoff> windowCutoffOrder() {
        return windowCutoffOrder;
    }

    /** The cut-off of each marker in {@link #eligible}. */
    public List<Cutoff> cutoffOrder() {
        return cutoffOrder;
    }

    /** Next batch of rows inside the window, oldest id first, after {@code id > ?}. */
    public String selectCandidatesSql() {
        return "SELECT o.id, o.created_at FROM " + table + " o WHERE o.id > ? AND " + window
                + " ORDER BY o.id LIMIT ?";
    }

    /**
     * Moves the given rows in one statement, so a row is never lost or copied twice. The whole rule is checked
     * here, against the rows as they are now, so a candidate held back by a guard stays in the live table.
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
