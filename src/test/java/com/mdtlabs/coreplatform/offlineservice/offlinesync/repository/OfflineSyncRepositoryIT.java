package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Runs {@link OfflineSyncRepository#GET_HH_DATA_BY_REFERENCE_IDS} against a real PostgreSQL, because the
 * defect it guards (rows hidden by a jsonb {@code request_data -> 'id'} comparison) cannot show up in a mock.
 * Only the columns the query reads are created. Not run by surefire's default includes; run with
 * {@code mvn test -Dtest=OfflineSyncRepositoryIT}.
 */
class OfflineSyncRepositoryIT {

    private static final String HOUSEHOLD = "Household";
    private static final String MEMBER = "HouseholdMember";
    private static final String SUCCESS = "Success";
    private static final String FAILED = "Failed";
    private static final String NO_FHIR_ID = null;
    private static final String NULL_ID_DATA = "{\"id\": null}";
    private static final String HOUSEHOLD_REF = "HH-REF-1";

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    private static Connection connection;

    @BeforeAll
    static void startDatabase() throws SQLException {
        POSTGRES.start();
        connection = POSTGRES.createConnection("");
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE offline_sync (id SERIAL PRIMARY KEY, type VARCHAR(255),"
                    + " reference_id VARCHAR(255), fhir_id VARCHAR(255), status VARCHAR(255),"
                    + " request_data jsonb, is_deleted BOOLEAN DEFAULT false)");
        }
    }

    @AfterAll
    static void stopDatabase() throws SQLException {
        connection.close();
        POSTGRES.stop();
    }

    @BeforeEach
    void emptyTable() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE offline_sync RESTART IDENTITY");
        }
    }

    /** Test 1: a member stored before UHIS-3190 has request_data.id = null. */
    @Test
    void historicalMemberWithNullRequestDataIdIsReturned() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(MEMBER, "M-REF-1", "M-FHIR-1", SUCCESS, memberData(HOUSEHOLD_REF, null), false);

        assertRow(lookup("M-REF-1").get(0), "M-REF-1", HOUSEHOLD_REF, "M-FHIR-1", "HH-FHIR-1");
    }

    /** Test 2: a member created after UHIS-3190 carries its generated FHIR id in request_data.id. */
    @Test
    void newMemberWithPopulatedRequestDataIdIsReturned() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(MEMBER, "M-REF-1", "700000279752", SUCCESS, memberData(HOUSEHOLD_REF, "700000279752"), false);

        assertRow(lookup("M-REF-1").get(0), "M-REF-1", HOUSEHOLD_REF, "700000279752", "HH-FHIR-1");
    }

    /** Test 3: a nested child resolves to its own member id and to the household of its parent. */
    @Test
    void nestedChildKeepsParentHouseholdAndHasMemberId() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, "{\"id\": \"HH-FHIR-1\"}", false);
        insert(MEMBER, "MOTHER-REF", "700000000001", SUCCESS, memberData(HOUSEHOLD_REF, "700000000001"), false);
        insert(MEMBER, "CHILD-REF", "700000000002", SUCCESS, memberData(HOUSEHOLD_REF, "700000000002"), false);

        assertRow(lookup("CHILD-REF").get(0), "CHILD-REF", HOUSEHOLD_REF, "700000000002", "HH-FHIR-1");
    }

    /** Test 4: a newer row without a FHIR id must not shadow the older row that has one. */
    @Test
    void newerMemberRowWithoutFhirIdDoesNotShadowOlderRow() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(MEMBER, "M-REF-1", "M-FHIR-1", SUCCESS, memberData(HOUSEHOLD_REF, "M-FHIR-1"), false);
        insert(MEMBER, "M-REF-1", NO_FHIR_ID, "InProgress", memberData(HOUSEHOLD_REF, null), false);

        assertRow(lookup("M-REF-1").get(0), "M-REF-1", HOUSEHOLD_REF, "M-FHIR-1", "HH-FHIR-1");
    }

    /** Test 4b: the same shadowing protection applies to the household rows. */
    @Test
    void newerHouseholdRowWithoutFhirIdDoesNotShadowOlderRow() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(HOUSEHOLD, HOUSEHOLD_REF, NO_FHIR_ID, FAILED, NULL_ID_DATA, false);
        insert(MEMBER, "M-REF-1", "M-FHIR-1", SUCCESS, memberData(HOUSEHOLD_REF, "M-FHIR-1"), false);

        assertRow(lookup("M-REF-1").get(0), "M-REF-1", HOUSEHOLD_REF, "M-FHIR-1", "HH-FHIR-1");
        assertRow(lookup(HOUSEHOLD_REF).get(0), HOUSEHOLD_REF, HOUSEHOLD_REF, null, "HH-FHIR-1");
    }

    /** A household-only reference resolves whether its request_data.id is null (create) or set (retry). */
    @Test
    void householdOnlyReferenceResolvesForNullAndPopulatedRequestDataId() throws SQLException {
        insert(HOUSEHOLD, "HH-OLD", "HH-FHIR-OLD", SUCCESS, NULL_ID_DATA, false);
        insert(HOUSEHOLD, "HH-NEW", "HH-FHIR-NEW", SUCCESS, "{\"id\": \"HH-FHIR-NEW\"}", false);

        List<Row> rows = lookup("HH-OLD", "HH-NEW");

        assertRow(rows.get(0), "HH-OLD", "HH-OLD", null, "HH-FHIR-OLD");
        assertRow(rows.get(1), "HH-NEW", "HH-NEW", null, "HH-FHIR-NEW");
    }

    /** Test 5: deleted rows, and rows that never got a FHIR id, are not selected. */
    @Test
    void deletedAndFhirlessFailedRowsAreNotSelected() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(MEMBER, "DELETED-REF", "M-FHIR-DELETED", SUCCESS, memberData(HOUSEHOLD_REF, "M-FHIR-DELETED"), true);
        insert(MEMBER, "FAILED-REF", NO_FHIR_ID, FAILED, memberData(HOUSEHOLD_REF, null), false);

        assertRow(lookup("DELETED-REF").get(0), "DELETED-REF", null, null, null);
        assertRow(lookup("FAILED-REF").get(0), "FAILED-REF", null, null, null);
    }

    /** A deleted newer row must not hide a live older one either. */
    @Test
    void deletedNewerRowDoesNotHideLiveRow() throws SQLException {
        insert(HOUSEHOLD, HOUSEHOLD_REF, "HH-FHIR-1", SUCCESS, NULL_ID_DATA, false);
        insert(MEMBER, "M-REF-1", "M-FHIR-1", SUCCESS, memberData(HOUSEHOLD_REF, "M-FHIR-1"), false);
        insert(MEMBER, "M-REF-1", "M-FHIR-STALE", SUCCESS, memberData(HOUSEHOLD_REF, "M-FHIR-STALE"), true);

        assertRow(lookup("M-REF-1").get(0), "M-REF-1", HOUSEHOLD_REF, "M-FHIR-1", "HH-FHIR-1");
    }

    /** Test 6: several references in one call keep their own household/member pairs, in input order. */
    @Test
    void multipleReferencesDoNotMixHouseholdsAndMembers() throws SQLException {
        insert(HOUSEHOLD, "HH-A", "HH-FHIR-A", SUCCESS, NULL_ID_DATA, false);
        insert(HOUSEHOLD, "HH-B", "HH-FHIR-B", SUCCESS, "{\"id\": \"HH-FHIR-B\"}", false);
        insert(MEMBER, "M-A1", "M-FHIR-A1", SUCCESS, memberData("HH-A", null), false);
        insert(MEMBER, "M-B1", "M-FHIR-B1", SUCCESS, memberData("HH-B", "M-FHIR-B1"), false);
        insert(MEMBER, "M-B2", "M-FHIR-B2", SUCCESS, memberData("HH-B", "M-FHIR-B2"), false);

        List<Row> rows = lookup("M-B2", "UNKNOWN", "M-A1", "HH-B", "M-B1");

        assertEquals(5, rows.size());
        assertRow(rows.get(0), "M-B2", "HH-B", "M-FHIR-B2", "HH-FHIR-B");
        assertRow(rows.get(1), "UNKNOWN", null, null, null);
        assertRow(rows.get(2), "M-A1", "HH-A", "M-FHIR-A1", "HH-FHIR-A");
        assertRow(rows.get(3), "HH-B", "HH-B", null, "HH-FHIR-B");
        assertRow(rows.get(4), "M-B1", "HH-B", "M-FHIR-B1", "HH-FHIR-B");
    }

    private static String memberData(String householdReferenceId, String id) {
        String idJson = id == null ? "null" : "\"" + id + "\"";
        return "{\"id\": " + idJson + ", \"householdReferenceId\": \"" + householdReferenceId + "\"}";
    }

    private static void insert(String type, String referenceId, String fhirId, String status, String requestData,
            boolean deleted) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO offline_sync (type, reference_id, fhir_id, status, request_data, is_deleted)"
                        + " VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?)")) {
            statement.setString(1, type);
            statement.setString(2, referenceId);
            statement.setString(3, fhirId);
            statement.setString(4, status);
            statement.setString(5, requestData);
            statement.setBoolean(6, deleted);
            statement.executeUpdate();
        }
    }

    private static List<Row> lookup(String... referenceIds) throws SQLException {
        String sql = OfflineSyncRepository.GET_HH_DATA_BY_REFERENCE_IDS.replace(":referenceIds", "?");
        List<Row> rows = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, String.join(",", referenceIds));
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    rows.add(new Row(result.getString("referenceId"), result.getString("householdReferenceId"),
                            result.getString("memberId"), result.getString("householdId")));
                }
            }
        }
        return rows;
    }

    private static void assertRow(Row row, String referenceId, String householdReferenceId, String memberId,
            String householdId) {
        assertEquals(referenceId, row.referenceId());
        assertEquals(householdReferenceId, row.householdReferenceId());
        assertEquals(memberId, row.memberId());
        assertEquals(householdId, row.householdId());
    }

    private record Row(String referenceId, String householdReferenceId, String memberId, String householdId) {
    }
}
