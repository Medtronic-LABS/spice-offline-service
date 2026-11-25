package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Database access of the archive job, so the job's own logic can be tested without a database.
 */
public interface ArchiveStore {

    /**
     * The values that decide which rows are old enough.
     *
     * @param successBefore    a Success row last updated before this may move
     * @param nonSuccessBefore a row in any other status last updated before this may move
     * @param logSuccessBefore a Success log row created before this may move
     * @param migration        the shorter window of migrated rows
     */
    record Retention(Instant successBefore, Instant nonSuccessBefore, Instant logSuccessBefore, Migration migration) {
    }

    /**
     * Migrated rows: a Success row of one of {@code types}, sent from one of {@code deviceIds} with
     * {@code appVersion}, may move once last updated before {@code successBefore}. With no device ids nothing
     * matches, which turns the window off.
     *
     * @param deviceIds lower-case, trimmed
     */
    record Migration(Instant successBefore, List<String> types, List<String> deviceIds, String appVersion) {

        public static Migration off(Instant successBefore) {
            return new Migration(successBefore, List.of(), List.of(), "");
        }
    }

    /**
     * A row that may move.
     *
     * @param id        the row id
     * @param createdAt its created_at, which decides the archive partition
     */
    record Candidate(long id, Instant createdAt) {
    }

    /**
     * Columns of the live table that the archive table does not have. A move would lose their data, so the job
     * does not run for a table while this is not empty.
     */
    List<String> columnsMissingInArchive(ArchiveTarget target);

    /** The columns of the live table, copied by every move of a run; read once per run, not once per batch. */
    List<String> columns(ArchiveTarget target);

    /** The next rows that may move, oldest id first, with an id greater than {@code afterId}. */
    List<Candidate> findCandidates(ArchiveTarget target, long afterId, Retention retention, int limit);

    /** Makes sure the archive partition for the month of {@code createdAt} exists. */
    void ensurePartition(ArchiveTarget target, Instant createdAt);

    /**
     * Moves these rows, copying {@code columns}, to the archive, checking the rule again, and returns how many were moved. A row that no
     * longer qualifies is left where it is.
     */
    int move(ArchiveTarget target, List<String> columns, List<Long> ids, Retention retention);

    /** Dry run: rows that would move now, by status. */
    Map<String, Long> countEligible(ArchiveTarget target, Retention retention);
}
