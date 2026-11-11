package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Runs {@link OfflineSyncRepository#GET_IN_PROGRESS_COUNT_FILTERED} (behind {@code GET /offline-sync/count})
 * against a real PostgreSQL, because what it guards - jsonb path extraction of {@code spiceUserId} out of
 * {@code request_data}, including null / empty / missing nodes - cannot be shown by a mock. Only the columns the
 * query reads are created. Not run by surefire's default includes; run with
 * {@code mvn test -Dtest=OfflineSyncCountFilteredIT}.
 */
class OfflineSyncCountFilteredIT {

    private static final String HOUSEHOLD = "Household";
    private static final String HOUSEHOLD_MEMBER = "HouseholdMember";
    private static final String HOUSEHOLD_MEMBER_MAP = "HouseholdMemberMap";
    private static final String MEMBER_ASSESSMENT_FOLLOW_UP_MAP = "MemberAssessmentFollowUpMap";
    private static final String ASSESSMENT = "Assessment";
    private static final String FOLLOW_UPS = "FollowUps";
    private static final String IN_PROGRESS = "InProgress";
    private static final String SUCCESS = "Success";
    private static final String FAILED = "Failed";
    private static final String DEVICE_A = "device-a";
    private static final String DEVICE_B = "device-b";
    private static final Pattern NAMED_PARAMETER = Pattern.compile(":(\\w+)");

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    private static Connection connection;

    @BeforeAll
    static void startDatabase() throws SQLException {
        POSTGRES.start();
        connection = POSTGRES.createConnection("");
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE offline_sync (id SERIAL PRIMARY KEY, type VARCHAR(255),"
                    + " status VARCHAR(255), device_id VARCHAR(255), request_data jsonb,"
                    + " is_deleted BOOLEAN DEFAULT false)");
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

    /** Test 1: a HouseholdMemberMap row is counted for the user in its first member's provenance. */
    @Test
    void householdMemberMapIsCountedForItsUser() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);

        assertEquals(1, count(null, null, null, List.of(5), null));
    }

    /** Test 2: without spiceUserIds nothing about the user is checked, whatever the row shape. */
    @Test
    void countWithoutUserFilterIsUnchanged() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": null}", false);
        insert(HOUSEHOLD, IN_PROGRESS, DEVICE_A, topLevel("9"), false);

        assertEquals(3, count(null, null, null, null, null));
        assertEquals(3, count(IN_PROGRESS, null, null, null, null));
        assertEquals(2, count(null, HOUSEHOLD_MEMBER_MAP, null, null, null));
    }

    /** Test 3: a row that belongs to another user is excluded. */
    @Test
    void householdMemberMapOfAnotherUserIsExcluded() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);

        assertEquals(0, count(null, null, null, List.of(8), null));
        assertEquals(1, count(null, null, null, List.of(8, 5), null));
    }

    /** Test 4: a member provenance without spiceUserId can never match. */
    @Test
    void householdMemberMapWithoutSpiceUserIdIsExcluded() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdId\": \"HH1\", \"householdMembers\": [{\"patientId\": \"P1\", \"provenance\": {}}]}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdId\": \"HH1\", \"householdMembers\": [{\"patientId\": \"P1\","
                        + " \"provenance\": {\"spiceUserId\": null}}]}", false);

        assertEquals(0, count(null, null, null, List.of(5), null));
    }

    /** Test 5: rows whose user id is at the top level or under encounter are found exactly as before. */
    @Test
    void existingRecordShapesKeepTheirBehaviour() throws SQLException {
        insert(HOUSEHOLD, IN_PROGRESS, DEVICE_A, topLevel("5"), false);
        insert(HOUSEHOLD_MEMBER, IN_PROGRESS, DEVICE_A, topLevel("5"), false);
        insert(FOLLOW_UPS, IN_PROGRESS, DEVICE_A, topLevel("5"), false);
        insert(ASSESSMENT, IN_PROGRESS, DEVICE_A,
                "{\"assessmentType\": \"ICCM\", \"encounter\": {\"provenance\": {\"spiceUserId\": 5}}}", false);
        insert(HOUSEHOLD, IN_PROGRESS, DEVICE_A, topLevel("6"), false);

        assertEquals(4, count(null, null, null, List.of(5), null));
        assertEquals(1, count(null, null, null, List.of(6), null));
        assertEquals(1, count(null, ASSESSMENT, "ICCM", List.of(5), null));
        assertEquals(0, count(null, ASSESSMENT, "OTHER", List.of(5), null));
    }

    /**
     * The top-level and encounter paths keep precedence over the household member fallback, so a row that
     * already resolved to one user is never re-attributed to the first member's user.
     */
    @Test
    void existingPathsTakePrecedenceOverHouseholdMemberFallback() throws SQLException {
        insert(HOUSEHOLD, IN_PROGRESS, DEVICE_A,
                "{\"provenance\": {\"spiceUserId\": 5}, \"householdMembers\":"
                        + " [{\"provenance\": {\"spiceUserId\": 7}}]}", false);

        assertEquals(1, count(null, null, null, List.of(5), null));
        assertEquals(0, count(null, null, null, List.of(7), null));
    }

    /** Test 6: null, empty, missing and malformed householdMembers raise no SQL error and never match. */
    @Test
    void absentOrEmptyHouseholdMembersNeverMatchAndNeverFail() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": null}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": []}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\"}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": [{}]}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": [null]}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": {}}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": \"x\"}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": [{\"provenance\": null}]}", false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, "null", false);

        assertEquals(0, count(null, null, null, List.of(5), null));
        assertEquals(9, count(null, null, null, null, null));
    }

    /** Test 7: several rows of different users are counted per requested user id. */
    @Test
    void multipleHouseholdMemberMapsAreCountedPerUser() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("8"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("8"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMapWithNumericUser(12), false);

        assertEquals(3, count(null, null, null, List.of(5), null));
        assertEquals(2, count(null, null, null, List.of(8), null));
        assertEquals(1, count(null, null, null, List.of(12), null));
        assertEquals(5, count(null, null, null, List.of(5, 8), null));
        assertEquals(6, count(null, null, null, List.of(5, 8, 12), null));
        assertEquals(0, count(null, null, null, List.of(99), null));
    }

    /** Test 8: status, type, deviceId and is_deleted still narrow the result next to spiceUserIds. */
    @Test
    void statusTypeDeviceAndDeletedFiltersStillApplyWithSpiceUserIds() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_B, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, FAILED, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, SUCCESS, DEVICE_A, memberMap("5"), false);
        insert(HOUSEHOLD_MEMBER_MAP, IN_PROGRESS, DEVICE_A, memberMap("5"), true);
        insert(HOUSEHOLD, IN_PROGRESS, DEVICE_A, topLevel("5"), false);

        assertEquals(5, count(null, null, null, List.of(5), null));
        assertEquals(3, count(IN_PROGRESS, null, null, List.of(5), null));
        assertEquals(1, count(FAILED, null, null, List.of(5), null));
        assertEquals(2, count(IN_PROGRESS, null, null, List.of(5), DEVICE_A));
        assertEquals(1, count(IN_PROGRESS, null, null, List.of(5), DEVICE_B));
        assertEquals(1, count(IN_PROGRESS, HOUSEHOLD_MEMBER_MAP, null, List.of(5), DEVICE_A));
        assertEquals(0, count(IN_PROGRESS, HOUSEHOLD_MEMBER_MAP, null, List.of(8), DEVICE_A));
        assertEquals(0, count(IN_PROGRESS, null, null, List.of(5), "device-unknown"));
    }

    /**
     * MemberAssessmentFollowUpMap keeps its provenance only inside assessments[i].encounter and followUps[i],
     * so it had the same gap as HouseholdMemberMap; both arrays are consulted, assessments first.
     */
    @Test
    void memberAssessmentFollowUpMapIsCountedFromAssessmentsOrFollowUps() throws SQLException {
        insert(MEMBER_ASSESSMENT_FOLLOW_UP_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdMemberId\": \"M1\", \"assessments\": [{\"encounter\": {\"provenance\":"
                        + " {\"spiceUserId\": 5}}}], \"followUps\": []}", false);
        insert(MEMBER_ASSESSMENT_FOLLOW_UP_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdMemberId\": \"M2\", \"assessments\": [], \"followUps\":"
                        + " [{\"provenance\": {\"spiceUserId\": 5}}]}", false);
        insert(MEMBER_ASSESSMENT_FOLLOW_UP_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdMemberId\": \"M3\", \"assessments\": [{\"encounter\": {\"provenance\":"
                        + " {\"spiceUserId\": 8}}}], \"followUps\": [{\"provenance\": {\"spiceUserId\": 5}}]}", false);
        insert(MEMBER_ASSESSMENT_FOLLOW_UP_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdMemberId\": \"M4\", \"assessments\": null, \"followUps\": null}", false);
        insert(MEMBER_ASSESSMENT_FOLLOW_UP_MAP, IN_PROGRESS, DEVICE_A,
                "{\"householdMemberId\": \"M5\", \"assessments\": [{}], \"followUps\": [{}]}", false);

        assertEquals(2, count(null, null, null, List.of(5), null));
        assertEquals(1, count(null, null, null, List.of(8), null));
        assertEquals(5, count(null, null, null, null, null));
    }

    /** A processed HouseholdMemberMap has householdMembers set to null (UHIS lifecycle), so it cannot be attributed. */
    @Test
    void processedHouseholdMemberMapIsNotAttributableToAUser() throws SQLException {
        insert(HOUSEHOLD_MEMBER_MAP, SUCCESS, DEVICE_A, "{\"householdId\": \"HH1\", \"householdMembers\": null}", false);

        assertEquals(1, count(SUCCESS, null, null, null, null));
        assertEquals(0, count(SUCCESS, null, null, List.of(5), null));
    }

    private static String memberMap(String spiceUserId) {
        return "{\"householdId\": \"HH100\", \"householdMembers\": [{\"patientId\": \"P101\","
                + " \"provenance\": {\"spiceUserId\": \"" + spiceUserId + "\"}}]}";
    }

    private static String memberMapWithNumericUser(int spiceUserId) {
        return "{\"householdId\": \"HH100\", \"householdMembers\": [{\"patientId\": \"P101\","
                + " \"provenance\": {\"spiceUserId\": " + spiceUserId + "}}]}";
    }

    private static String topLevel(String spiceUserId) {
        return "{\"provenance\": {\"spiceUserId\": " + spiceUserId + "}}";
    }

    private static void insert(String type, String status, String deviceId, String requestData, boolean deleted)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO offline_sync (type, status, device_id, request_data, is_deleted)"
                        + " VALUES (?, ?, ?, CAST(? AS jsonb), ?)")) {
            statement.setString(1, type);
            statement.setString(2, status);
            statement.setString(3, deviceId);
            statement.setString(4, requestData);
            statement.setBoolean(5, deleted);
            statement.executeUpdate();
        }
    }

    /**
     * Executes the production SQL constant unchanged. Each ":name" is turned into a positional "?" (one per
     * element for the spiceUserIds list, as Hibernate expands it) and bound in order of appearance.
     */
    private static long count(String status, String type, String assessmentType, List<Integer> spiceUserIds,
            String deviceId) throws SQLException {
        Map<String, Object> values = new java.util.HashMap<>();
        values.put("status", status);
        values.put("type", type);
        values.put("assessmentType", assessmentType);
        values.put("spiceUserIds", spiceUserIds);
        values.put("deviceId", deviceId);

        List<Object> bindings = new ArrayList<>();
        Matcher matcher = NAMED_PARAMETER.matcher(OfflineSyncRepository.GET_IN_PROGRESS_COUNT_FILTERED);
        StringBuilder sql = new StringBuilder();
        while (matcher.find()) {
            Object value = values.get(matcher.group(1));
            if (value instanceof List<?> list && !list.isEmpty()) {
                matcher.appendReplacement(sql, String.join(", ", java.util.Collections.nCopies(list.size(), "?")));
                bindings.addAll(list);
            } else {
                matcher.appendReplacement(sql, "?");
                bindings.add(value instanceof List<?> ? null : value);
            }
        }
        matcher.appendTail(sql);

        try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < bindings.size(); i++) {
                Object binding = bindings.get(i);
                if (binding == null) {
                    statement.setNull(i + 1, Types.NULL);
                } else if (binding instanceof Integer number) {
                    statement.setInt(i + 1, number);
                } else {
                    statement.setString(i + 1, (String) binding);
                }
            }
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }
}
