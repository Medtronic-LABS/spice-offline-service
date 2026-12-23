package com.mdtlabs.coreplatform.offlineservice.common.dto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Map;

import org.junit.jupiter.api.Test;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * UHIS-3826 (WB1-B8): the form versions a record was captured on arrive from the phone, are kept in offline_sync and
 * are still there when the record is read back to be sent on (or retried days later).
 */
class FormVersionRefDTOTest {

    private final ObjectMapper json = JsonMapper.builder().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false).build();

    private static final String FROM_PHONE = "{\"assessmentType\":\"ANC\",\"encounter\":{\"householdId\":\"h1\","
            + "\"formVersions\":[{\"formType\":\"anc\",\"definitionId\":41,\"version\":3},"
            + "{\"formType\":\"rmnch_anc_summary\",\"definitionId\":42,\"version\":1}]}}";

    @Test
    void theVersionsSurviveStorageAndReadBack() throws Exception {
        AssessmentDTO received = json.readValue(FROM_PHONE, AssessmentDTO.class);

        // as constructAssessmentData stores it, then processAssessmentData reads it back
        Map<String, Object> stored = json.convertValue(received, new TypeReference<>() { });
        AssessmentDTO readBack = json.readValue(json.writeValueAsString(stored), AssessmentDTO.class);

        assertEquals(2, readBack.getEncounter().getFormVersions().size());
        FormVersionRefDTO anc = readBack.getEncounter().getFormVersions().get(0);
        assertEquals("anc", anc.getFormType());
        assertEquals(41L, anc.getDefinitionId());
        assertEquals(3, anc.getVersion());
    }

    /** UHIS-3836: the app sends one version next to the assessment type. */
    @Test
    void theSingleVersionSurvivesStorageAndReadBack() throws Exception {
        AssessmentDTO received = json.readValue("{\"assessmentType\":\"ANC\",\"version\":3,\"encounter\":{}}", AssessmentDTO.class);

        Map<String, Object> stored = json.convertValue(received, new TypeReference<>() { });
        AssessmentDTO readBack = json.readValue(json.writeValueAsString(stored), AssessmentDTO.class);

        assertEquals(3L, readBack.getVersion());
    }

    @Test
    void aRecordFromAnOlderAppHasNoVersionsAndIsReadAsBefore() throws Exception {
        AssessmentDTO old = json.readValue("{\"assessmentType\":\"ANC\",\"encounter\":{\"householdId\":\"h1\"}}", AssessmentDTO.class);

        assertNull(old.getVersion());
        assertNull(old.getEncounter().getFormVersions());
        assertEquals("h1", old.getEncounter().getHouseholdId());
    }

    @Test
    void aHouseholdAndItsMembersKeepTheirRegistrationVersionsThroughStorage() throws Exception {
        String fromPhone = "{\"name\":\"H1\",\"formVersions\":[{\"formType\":\"household_registration\",\"version\":3}],"
                + "\"householdMembers\":[{\"name\":\"M1\",\"formVersions\":[{\"formType\":"
                + "\"household_member_registration\",\"version\":4}]}]}";
        HouseholdDTO received = json.readValue(fromPhone, HouseholdDTO.class);
        Map<String, Object> stored = json.convertValue(received, new TypeReference<>() {
        });

        HouseholdDTO readBack = json.convertValue(stored, HouseholdDTO.class);

        assertEquals("household_registration", readBack.getFormVersions().get(0).getFormType());
        assertEquals(3, readBack.getFormVersions().get(0).getVersion());
        assertEquals(4, readBack.getHouseholdMembers().get(0).getFormVersions().get(0).getVersion());
        HouseholdMemberDTO member = json.readValue("{\"name\":\"M2\"}", HouseholdMemberDTO.class);
        assertNull(member.getFormVersions());
    }
}
