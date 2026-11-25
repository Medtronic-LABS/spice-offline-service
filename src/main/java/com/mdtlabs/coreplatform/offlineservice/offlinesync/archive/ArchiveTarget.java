package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.util.List;
import java.util.stream.Stream;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * A live table and the archive table its old rows move to, with the rule that says which rows may move.
 * <p>
 * The rule has two SQL fragments with {@code ?} markers: the window (age and status, checked row by row) and the
 * guards (checks against other rows). Candidates are picked by the window alone, so the select walks the id index
 * and stops at the batch size. With the guards in it, the planner misjudged how many rows pass and scanned the
 * whole table for every batch. The move statement checks the whole rule against the rows as they are now, so a
 * candidate that a guard holds back, or that changed in between, is left alone. {@link #windowParams} and
 * {@link #params} list, in order, which value each marker takes.
 * </p>
 */
public enum ArchiveTarget {

    /**
     * Success rows not updated for the success window, and rows in any other status (Failed, InProgress,
     * Pending) not updated for the non-success window, which matches the Failed Sync screen's longest look-back.
     * Migrated Success rows of the migration types use the shorter migration window: device uploads
     * keep the full window because upload de-duplication only checks the live table, and the migration sends a
     * new requestId every time, so it never relies on that. A row only moves when every other live row of its
     * request is also old enough to move, so a failed row that is waiting for a retry never loses its parent map
     * row. Rows with a pending outbox message, soft-deleted rows and rows without a created_at (it is the
     * partition key) are left alone. IS DISTINCT FROM puts a NULL status in the non-success window instead of
     * never moving it.
     */
    OFFLINE_SYNC("offline_sync", "offline_sync_archive",
            "o.is_deleted = false\n  AND o.created_at IS NOT NULL\n  AND (" + offlineSyncAge("o") + ")",
            offlineSyncAgeParams(), """
            NOT EXISTS (SELECT 1 FROM offline_sync_outbox b
                        WHERE b.offline_sync_id = o.id AND b.publish_status = '%s')
              AND NOT EXISTS (SELECT 1 FROM offline_sync s
                              WHERE s.request_id = o.request_id AND s.id <> o.id AND s.is_deleted = false
                                AND NOT (%s))
            """.formatted(Constants.OUTBOX_PENDING, offlineSyncAge("s")),
            offlineSyncAgeParams()),

    /**
     * Success log rows older than the log success window, rows in any other status older than the non-success
     * window, except the newest "create" row of each user, which {@code fetchUserOfflineSyncDetails} reads to
     * show the user's last sync, however old it is. The test is written with IS DISTINCT FROM so a row whose
     * method_name is NULL (every row from before that column existed) is not skipped: NOT (NULL AND ...) would be
     * NULL, not true.
     */
    OFFLINE_SYNC_LOG("offline_sync_log", "offline_sync_log_archive", """
            o.created_at IS NOT NULL
              AND ((o.status = '%1$s' AND o.created_at < ?) OR (o.status IS DISTINCT FROM '%1$s' AND o.created_at < ?))
            """.formatted(Constants.SUCCESS), List.of(Param.LOG_SUCCESS, Param.NON_SUCCESS), """
            (o.method_name IS DISTINCT FROM '%1$s' OR o.created_by IS NULL
               OR o.id <> (SELECT max(n.id) FROM offline_sync_log n
                           WHERE n.method_name = o.method_name AND n.created_by = o.created_by))
            """.formatted(Constants.CREATE_METHOD),
            List.of());

    /** Which value a {@code ?} marker in the rule takes. */
    public enum Param {
        SUCCESS, NON_SUCCESS, LOG_SUCCESS, MIGRATION_SUCCESS, MIGRATION_TYPES, MIGRATION_DEVICE_IDS,
        MIGRATION_APP_VERSION
    }

    private final String table;
    private final String archiveTable;
    private final String window;
    private final String eligible;
    private final List<Param> windowParams;
    private final List<Param> params;

    /**
     * @param window       age and status checks
     * @param windowParams the value each marker in {@code window} takes, in order
     * @param guards       checks against other rows, applied by the move only
     * @param guardParams  the value each marker in {@code guards} takes, in order
     */
    ArchiveTarget(String table, String archiveTable, String window, List<Param> windowParams, String guards,
                  List<Param> guardParams) {
        this.table = table;
        this.archiveTable = archiveTable;
        this.window = window.strip();
        this.eligible = this.window + "\n  AND " + guards.strip();
        this.windowParams = windowParams;
        this.params = Stream.concat(windowParams.stream(), guardParams.stream()).toList();
    }

    /** Whether the offline_sync row {@code alias} is old enough for its status, type and source. */
    private static String offlineSyncAge(String alias) {
        return """
                (%1$s.status = '%2$s' AND %1$s.updated_at < ?)
                  OR (%1$s.status = '%2$s' AND %1$s.updated_at < ? AND %1$s.type = ANY(?)
                      AND LOWER(TRIM(%1$s.device_id)) = ANY(?) AND %1$s.app_version = ?)
                  OR (%1$s.status IS DISTINCT FROM '%2$s' AND %1$s.updated_at < ?)""".formatted(alias, Constants.SUCCESS);
    }

    private static List<Param> offlineSyncAgeParams() {
        return List.of(Param.SUCCESS, Param.MIGRATION_SUCCESS, Param.MIGRATION_TYPES, Param.MIGRATION_DEVICE_IDS,
                Param.MIGRATION_APP_VERSION, Param.NON_SUCCESS);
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

    /** The value of each marker in {@link #window}. */
    public List<Param> windowParams() {
        return windowParams;
    }

    /** The value of each marker in {@link #eligible}. */
    public List<Param> params() {
        return params;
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
