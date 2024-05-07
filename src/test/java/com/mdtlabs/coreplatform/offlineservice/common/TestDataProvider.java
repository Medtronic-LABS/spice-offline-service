package com.mdtlabs.coreplatform.offlineservice.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import org.springframework.messaging.MessageHeaders;

import java.io.ByteArrayInputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * This class used to set testData for unit Testcases
 */
public class TestDataProvider {

    /**
     * Get Household Object For Test Data
     *
     * @return HouseholdDTO Object
     */
    public static HouseholdDTO getHouseholdData() {
        HouseholdDTO householdDTO = new HouseholdDTO();
        householdDTO.setHouseholdNo(TestConstants.ONE);
        householdDTO.setName(TestConstants.NAME);
        householdDTO.setReferenceId(TestConstants.ONE.toString());
        householdDTO.setHeadPhoneNumber(TestConstants.PHONE_NUMBER);
        householdDTO.setHouseholdMembers(List.of(getHouseHoldMember()));
        return householdDTO;
    }

    /**
     * Get Household Member for TestData
     *
     * @return HouseholdMember data
     */
    public static HouseholdMemberDTO getHouseHoldMember() {
        HouseholdMemberDTO householdMemberDTO = new HouseholdMemberDTO();
        householdMemberDTO.setGender(TestConstants.GENDER);
        householdMemberDTO.setName(TestConstants.NAME);
        householdMemberDTO.setReferenceId(TestConstants.ONE.toString());
        householdMemberDTO.setHouseholdHeadRelationship(TestConstants.NAME);
        householdMemberDTO.setPhoneNumber(TestConstants.PHONE_NUMBER);
        return householdMemberDTO;
    }

    /**
     * Get Offline Sync for TestData
     *
     * @return OfflineSync data
     */
    public static OfflineSyncDTO getOfflineSyncDTO() {
        OfflineSyncDTO offlineSyncDTO = new OfflineSyncDTO();
        offlineSyncDTO.setType(Constants.HOUSEHOLD);
        offlineSyncDTO.setFhirId(TestConstants.FHIR_ID);
        offlineSyncDTO.setStatus(Constants.SUCCESS);
        offlineSyncDTO.setReferenceId(TestConstants.ONE.toString());
        return offlineSyncDTO;
    }

    /**
     * Get S3 File for TestData
     *
     * @return S3File data
     */
    public static FileDTO getFile() {
        FileDTO fileDTO = new FileDTO();
        fileDTO.setInputStream(new ByteArrayInputStream(TestConstants.INPUT_BYTES));
        fileDTO.setContentLength(TestConstants.TWO);
        return fileDTO;
    }

    /**
     * Get Assessment Object For Test Data
     *
     * @return AssessmentDTO Object
     */
    public static AssessmentDTO getAssessmentData() {
        AssessmentDTO assessmentDTO = new AssessmentDTO();
        assessmentDTO.getEncounter().setHouseholdId(TestConstants.HOUSEHOLD_ID);
        assessmentDTO.getEncounter().setMemberId(TestConstants.MEMBER_ID);
        assessmentDTO.getEncounter().setPatientId(TestConstants.PATIENT_ID);
        assessmentDTO.setAssessmentType(TestConstants.ICCM);
        assessmentDTO.setReferenceId(TestConstants.ONE.toString());
        return assessmentDTO;
    }

    /**
     * Get offline sync For Test Data
     *
     * @param requestId   - Request ID
     * @param requestData - Request Data
     * @param type        - Type
     * @param status      - Status
     * @return OfflineSync
     */
    public static OfflineSync getOfflineSync(String requestId, Map<String, Object> requestData, String type, String status) {
        OfflineSync offlineSync = new OfflineSync();
        offlineSync.setId(TestConstants.ONE);
        offlineSync.setRequestId(requestId);
        offlineSync.setReferenceId(TestConstants.ONE.toString());
        offlineSync.setType(type);
        offlineSync.setRequestData(requestData);
        offlineSync.setStatus(status);
        return offlineSync;
    }

    /**
     * Get message headers For Test Data
     *
     * @param trackId      - Track ID
     * @param childTraceId - child Track ID
     * @return MessageHeaders
     */
    public static MessageHeaders getMessageHeader(Long trackId, List<Long> childTraceId) {
        Map<String, Object> headerParams = new HashMap<>();
        headerParams.put(Constants.FIELD_CHILD_TRACE_ID, !childTraceId.isEmpty() ?
                String.join(Constants.COMMA, childTraceId.stream().map(id -> id.toString()).toList())
                : String.valueOf(Constants.ZERO));
        headerParams.put(Constants.FIELD_TRACE_ID, trackId);
        headerParams.put(Constants.FIELD_MESSAGE_GROUP_ID, TestConstants.ONE);
        headerParams.put(Constants.FIELD_MESSAGE_DEDUPLICATION_ID, TestConstants.HASH_STRING);
        return new MessageHeaders(headerParams);
    }

    /**
     * Serialize data
     *
     * @param data - Object data
     * @return String
     */
    public static String serializeData(Object data) throws JsonProcessingException {
        ObjectMapper objectMapper = new ObjectMapper();
        return objectMapper.writeValueAsString(data);
    }

    /**
     * Convert to Hashmap
     *
     * @param data - Object data
     * @return String
     */
    public static Map<String, Object> convertToHashMap(Object data) {
        ObjectMapper objectMapper = new ObjectMapper();
        return objectMapper.convertValue(data, new TypeReference<>() {
        });
    }
}
