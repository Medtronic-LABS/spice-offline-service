package com.mdtlabs.coreplatform.offlineservice.offlinesync.archive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.hibernate.Session;
import org.hibernate.jdbc.ReturningWork;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Candidate;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Migration;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.archive.ArchiveStore.Retention;

import jakarta.persistence.EntityManager;

class JdbcArchiveStoreTest {

    private static final Instant SUCCESS_BEFORE = Instant.parse("2026-10-13T04:00:00Z");

    private static final Instant NON_SUCCESS_BEFORE = Instant.parse("2026-08-14T04:00:00Z");

    private static final Instant LOG_SUCCESS_BEFORE = Instant.parse("2026-11-05T04:00:00Z");

    private static final Instant MIGRATION_SUCCESS_BEFORE = Instant.parse("2026-11-06T04:00:00Z");

    private static final Retention RETENTION = new Retention(SUCCESS_BEFORE, NON_SUCCESS_BEFORE, LOG_SUCCESS_BEFORE,
            new Migration(MIGRATION_SUCCESS_BEFORE, List.of("Assessment"), List.of("dev-1"), "1.0.0"));

    private Session session;

    private Connection connection;

    private JdbcArchiveStore store;

    @BeforeEach
    void setUp() {
        session = mock(Session.class);
        connection = mock(Connection.class);
        EntityManager entityManager = mock(EntityManager.class);
        when(entityManager.unwrap(Session.class)).thenReturn(session);
        when(session.doReturningWork(any())).thenAnswer(call -> call.<ReturningWork<?>>getArgument(0).execute(connection));
        store = new JdbcArchiveStore(mock(PlatformTransactionManager.class));
        ReflectionTestUtils.setField(store, "entityManager", entityManager);
    }

    /** A one-column result set of the given values. */
    private static ResultSet rowsOf(String... values) throws SQLException {
        ResultSet rows = mock(ResultSet.class);
        Iterator<String> remaining = List.of(values).iterator();
        String[] current = new String[1];
        when(rows.next()).thenAnswer(call -> {
            if (!remaining.hasNext()) {
                return false;
            }
            current[0] = remaining.next();
            return true;
        });
        when(rows.getString(1)).thenAnswer(call -> current[0]);
        return rows;
    }

    private static Calendar utc() {
        return argThat(calendar -> "UTC".equals(calendar.getTimeZone().getID()));
    }

    @Test
    void reportsLiveColumnsTheArchiveTableDoesNotHave() throws SQLException {
        PreparedStatement live = mock(PreparedStatement.class);
        PreparedStatement archive = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(live, archive);
        ResultSet liveColumns = rowsOf("id", "created_at", "processing_started_at");
        ResultSet archiveColumns = rowsOf("id", "created_at");
        when(live.executeQuery()).thenReturn(liveColumns);
        when(archive.executeQuery()).thenReturn(archiveColumns);

        List<String> missing = store.columnsMissingInArchive(ArchiveTarget.OFFLINE_SYNC);

        assertEquals(List.of("processing_started_at"), missing);
        verify(live).setString(1, "offline_sync");
        verify(archive).setString(1, "offline_sync_archive");
    }

    @Test
    void readsTheLiveColumnsInTableOrder() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        ResultSet columns = rowsOf("id", "request_id", "created_at");
        when(statement.executeQuery()).thenReturn(columns);

        assertEquals(List.of("id", "request_id", "created_at"), store.columns(ArchiveTarget.OFFLINE_SYNC_LOG));
        verify(statement).setString(1, "offline_sync_log");
    }

    /** The age binds of one offline_sync row, from {@code start}: Success, migrated Success, then any other status. */
    private void verifyOfflineSyncAgeBinds(InOrder binds, PreparedStatement statement, int start, Array types,
                                           Array deviceIds) throws SQLException {
        binds.verify(statement).setTimestamp(eq(start), eq(Timestamp.from(SUCCESS_BEFORE)), utc());
        binds.verify(statement).setTimestamp(eq(start + 1), eq(Timestamp.from(MIGRATION_SUCCESS_BEFORE)), utc());
        binds.verify(statement).setArray(start + 2, types);
        binds.verify(statement).setArray(start + 3, deviceIds);
        binds.verify(statement).setString(start + 4, "1.0.0");
        binds.verify(statement).setTimestamp(eq(start + 5), eq(Timestamp.from(NON_SUCCESS_BEFORE)), utc());
    }

    @Test
    void findsCandidatesAfterTheLastIdWithTheWindowValuesAsUtc() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(ArchiveTarget.OFFLINE_SYNC.selectCandidatesSql())).thenReturn(statement);
        Array types = mock(Array.class);
        Array deviceIds = mock(Array.class);
        when(connection.createArrayOf("text", new Object[] {"Assessment"})).thenReturn(types);
        when(connection.createArrayOf("text", new Object[] {"dev-1"})).thenReturn(deviceIds);
        ResultSet rows = mock(ResultSet.class);
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getLong(1)).thenReturn(11L, 12L);
        Instant first = Instant.parse("2026-03-31T23:30:00Z");
        Instant second = Instant.parse("2026-04-01T00:30:00Z");
        when(rows.getTimestamp(eq(2), utc())).thenReturn(Timestamp.from(first), Timestamp.from(second));

        List<Candidate> candidates = store.findCandidates(ArchiveTarget.OFFLINE_SYNC, 10L, RETENTION, 500);

        assertEquals(List.of(new Candidate(11L, first), new Candidate(12L, second)), candidates);
        InOrder binds = inOrder(statement);
        binds.verify(statement).setLong(1, 10L);
        verifyOfflineSyncAgeBinds(binds, statement, 2, types, deviceIds);
        binds.verify(statement).setInt(8, 500);
    }

    @Test
    void movesWithEveryValueOfTheWholeRuleAfterTheIdsSoSiblingsAreAgedTheSameWay() throws SQLException {
        List<String> columns = List.of("id", "created_at");
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(ArchiveTarget.OFFLINE_SYNC.moveSql(columns))).thenReturn(statement);
        Array types = mock(Array.class);
        Array deviceIds = mock(Array.class);
        when(connection.createArrayOf("text", new Object[] {"Assessment"})).thenReturn(types);
        when(connection.createArrayOf("text", new Object[] {"dev-1"})).thenReturn(deviceIds);

        store.move(ArchiveTarget.OFFLINE_SYNC, columns, List.of(1L), RETENTION);

        InOrder binds = inOrder(statement);
        verifyOfflineSyncAgeBinds(binds, statement, 2, types, deviceIds);
        verifyOfflineSyncAgeBinds(binds, statement, 8, types, deviceIds);
    }

    @Test
    void ensuresTheArchivePartitionForTheRowsMonth() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        Instant createdAt = Instant.parse("2026-02-01T00:30:00Z");

        store.ensurePartition(ArchiveTarget.OFFLINE_SYNC_LOG, createdAt);

        verify(statement).setString(1, "offline_sync_log_archive");
        verify(statement).setTimestamp(eq(2), eq(Timestamp.from(createdAt)), utc());
        verify(statement).execute();
    }

    @Test
    void movesTheIdsAsOneArrayAndReturnsTheMovedCount() throws SQLException {
        List<String> columns = List.of("id", "created_at");
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(ArchiveTarget.OFFLINE_SYNC_LOG.moveSql(columns))).thenReturn(statement);
        Array ids = mock(Array.class);
        when(connection.createArrayOf("bigint", new Object[] {1L, 2L})).thenReturn(ids);
        when(statement.executeUpdate()).thenReturn(2);

        int moved = store.move(ArchiveTarget.OFFLINE_SYNC_LOG, columns, List.of(1L, 2L), RETENTION);

        assertEquals(2, moved);
        InOrder binds = inOrder(statement);
        binds.verify(statement).setArray(1, ids);
        binds.verify(statement).setTimestamp(eq(2), eq(Timestamp.from(LOG_SUCCESS_BEFORE)), utc());
        binds.verify(statement).setTimestamp(eq(3), eq(Timestamp.from(NON_SUCCESS_BEFORE)), utc());
    }

    @Test
    void aMoveWhoseTransactionGivesNoResultCountsAsNothingMoved() {
        doReturn(null).when(session).doReturningWork(any());

        assertEquals(0, store.move(ArchiveTarget.OFFLINE_SYNC, List.of("id"), List.of(1L), RETENTION));
    }

    @Test
    void countsEligibleRowsByStatus() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(ArchiveTarget.OFFLINE_SYNC_LOG.countEligibleSql())).thenReturn(statement);
        ResultSet rows = mock(ResultSet.class);
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getString(1)).thenReturn("Success", "Failed");
        when(rows.getLong(2)).thenReturn(7L, 3L);

        Map<String, Long> counts = store.countEligible(ArchiveTarget.OFFLINE_SYNC_LOG, RETENTION);

        assertEquals(Map.of("Success", 7L, "Failed", 3L), counts);
        verify(statement).setTimestamp(eq(1), eq(Timestamp.from(LOG_SUCCESS_BEFORE)), utc());
        verify(statement).setTimestamp(eq(2), eq(Timestamp.from(NON_SUCCESS_BEFORE)), utc());
    }

    @Test
    void aFailedStatementIsRethrownWithTheDatabaseMessage() throws SQLException {
        SQLException cause = new SQLException("relation \"offline_sync_archive\" does not exist");
        when(connection.prepareStatement(anyString())).thenThrow(cause);

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> store.columns(ArchiveTarget.OFFLINE_SYNC));

        assertEquals("Archive statement failed: relation \"offline_sync_archive\" does not exist", failure.getMessage());
        assertSame(cause, failure.getCause());
    }
}
