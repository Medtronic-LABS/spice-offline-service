package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;

import org.hibernate.Session;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;

/**
 * Runs the archive SQL. Each call is its own transaction, so a move commits batch by batch.
 */
@Repository
@ConditionalOnProperty(name = "app.archive.enabled", havingValue = "true")
public class JdbcArchiveStore implements ArchiveStore {

    private static final String COLUMNS_SQL = "SELECT column_name FROM information_schema.columns "
            + "WHERE table_schema = current_schema() AND table_name = ? ORDER BY ordinal_position";

    private static final String ENSURE_PARTITION_SQL =
            "SELECT ensure_offline_archive_partition(CAST(quote_ident(current_schema()) || '.' || quote_ident(?) AS regclass), ?)";

    private final TransactionTemplate transactions;

    @PersistenceContext
    private EntityManager entityManager;

    public JdbcArchiveStore(PlatformTransactionManager transactionManager) {
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @Override
    public List<String> columnsMissingInArchive(ArchiveTarget target) {
        return inTransaction(connection -> {
            List<String> missing = new ArrayList<>(columns(connection, target.table()));
            missing.removeAll(columns(connection, target.archiveTable()));
            return missing;
        });
    }

    @Override
    public List<Candidate> findCandidates(ArchiveTarget target, long afterId, Retention retention, int limit) {
        return inTransaction(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(target.selectCandidatesSql())) {
                statement.setLong(1, afterId);
                int next = bind(connection, statement, 2, target.windowParams(), retention);
                statement.setInt(next, limit);
                List<Candidate> candidates = new ArrayList<>();
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        candidates.add(new Candidate(rows.getLong(1), rows.getTimestamp(2, utc()).toInstant()));
                    }
                }
                return candidates;
            }
        });
    }

    @Override
    public void ensurePartition(ArchiveTarget target, Instant createdAt) {
        inTransaction(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(ENSURE_PARTITION_SQL)) {
                statement.setString(1, target.archiveTable());
                statement.setTimestamp(2, Timestamp.from(createdAt), utc());
                statement.execute();
                return null;
            }
        });
    }

    @Override
    public List<String> columns(ArchiveTarget target) {
        return inTransaction(connection -> List.copyOf(columns(connection, target.table())));
    }

    @Override
    public int move(ArchiveTarget target, List<String> columns, List<Long> ids, Retention retention) {
        Integer moved = inTransaction(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(target.moveSql(columns))) {
                Array idArray = connection.createArrayOf("bigint", ids.toArray());
                statement.setArray(1, idArray);
                bind(connection, statement, 2, target.params(), retention);
                return statement.executeUpdate();
            }
        });
        // A transaction that gives back no result counts as nothing moved.
        return Objects.requireNonNullElse(moved, 0);
    }

    @Override
    public Map<String, Long> countEligible(ArchiveTarget target, Retention retention) {
        return inTransaction(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(target.countEligibleSql())) {
                bind(connection, statement, 1, target.params(), retention);
                Map<String, Long> counts = new LinkedHashMap<>();
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        counts.put(rows.getString(1), rows.getLong(2));
                    }
                }
                return counts;
            }
        });
    }

    private static int bind(Connection connection, PreparedStatement statement, int start,
                            List<ArchiveTarget.Param> params, Retention retention) throws SQLException {
        Migration migration = retention.migration();
        int index = start;
        for (ArchiveTarget.Param param : params) {
            switch (param) {
                case SUCCESS -> setTime(statement, index, retention.successBefore());
                case NON_SUCCESS -> setTime(statement, index, retention.nonSuccessBefore());
                case LOG_SUCCESS -> setTime(statement, index, retention.logSuccessBefore());
                case MIGRATION_SUCCESS -> setTime(statement, index, migration.successBefore());
                case MIGRATION_TYPES -> setTexts(connection, statement, index, migration.types());
                case MIGRATION_DEVICE_IDS -> setTexts(connection, statement, index, migration.deviceIds());
                case MIGRATION_APP_VERSION -> statement.setString(index, migration.appVersion());
            }
            index++;
        }
        return index;
    }

    private static void setTime(PreparedStatement statement, int index, Instant time) throws SQLException {
        statement.setTimestamp(index, Timestamp.from(time), utc());
    }

    private static void setTexts(Connection connection, PreparedStatement statement, int index, List<String> values)
            throws SQLException {
        statement.setArray(index, connection.createArrayOf("text", values.toArray()));
    }

    /** Reads and binds timestamps as UTC, whatever the pod's default zone, to match how the months are grouped. */
    private static Calendar utc() {
        return Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    }

    private Set<String> columns(Connection connection, String table) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(COLUMNS_SQL)) {
            statement.setString(1, table);
            Set<String> names = new LinkedHashSet<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    names.add(rows.getString(1));
                }
            }
            return names;
        }
    }

    private <T> T inTransaction(SqlWork<T> work) {
        return transactions.execute(status -> entityManager.unwrap(Session.class).doReturningWork(connection -> {
            try {
                return work.apply(connection);
            } catch (SQLException exception) {
                throw new IllegalStateException("Archive statement failed: " + exception.getMessage(), exception);
            }
        }));
    }

    @FunctionalInterface
    private interface SqlWork<T> {
        T apply(Connection connection) throws SQLException;
    }
}
