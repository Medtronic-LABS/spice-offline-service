package com.mdtlabs.coreplatform.offlineservice.common;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.util.StdDateFormat;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.EncounterDetailsDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberSequenceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ProvenanceDTO;
import com.mdtlabs.coreplatform.offlineservice.common.enumeration.AppointmentType;
import com.mdtlabs.coreplatform.offlineservice.common.enumeration.CallStatus;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
import org.springframework.messaging.MessageHeaders;
import org.springframework.mock.web.MockMultipartFile;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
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
        householdDTO.setProvenance(getProvenance());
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
        householdMemberDTO.setHouseholdId(TestConstants.ONE.toString());
        householdMemberDTO.setName(TestConstants.NAME);
        householdMemberDTO.setReferenceId(TestConstants.ONE.toString());
        householdMemberDTO.setHouseholdHeadRelationship(TestConstants.NAME);
        householdMemberDTO.setPhoneNumber(TestConstants.PHONE_NUMBER);
        householdMemberDTO.setProvenance(getProvenance());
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
        assessmentDTO.setEncounter(getEncounterDetailsDTO());
        assessmentDTO.getEncounter().setHouseholdId(TestConstants.HOUSEHOLD_ID);
        assessmentDTO.getEncounter().setMemberId(TestConstants.MEMBER_ID);
        assessmentDTO.getEncounter().setPatientId(TestConstants.PATIENT_ID);
        assessmentDTO.setAssessmentType(TestConstants.ICCM);
        assessmentDTO.setReferenceId(TestConstants.ONE.toString());
        return assessmentDTO;
    }

    /**
     * Get EncounterDetailsDTO for TestData
     *
     * @return EncounterDetailsDTO data
     */
    public static EncounterDetailsDTO getEncounterDetailsDTO() {
        EncounterDetailsDTO encounterDetailsDTO = new EncounterDetailsDTO();
        encounterDetailsDTO.setHouseholdId(TestConstants.HOUSEHOLD_ID);
        encounterDetailsDTO.setMemberId(TestConstants.MEMBER_ID);
        encounterDetailsDTO.setPatientId(TestConstants.PATIENT_ID);
        return encounterDetailsDTO;
    }

    /**
     * Get offline sync For Test Data
     *
     * @param requestId   - Request ID
     * @param requestData - Request Data
     * @param requestTime - Request Time
     * @param type        - Type
     * @param status      - Status
     * @return OfflineSync
     */
    public static OfflineSync getOfflineSync(String requestId, Map<String, Object> requestData,
                                             Date requestTime, String type, String status) {
        OfflineSync offlineSync = new OfflineSync();
        offlineSync.setId(TestConstants.ONE);
        offlineSync.setRequestId(requestId);
        offlineSync.setReferenceId(TestConstants.ONE.toString());
        offlineSync.setType(type);
        offlineSync.setRequestData(requestData);
        offlineSync.setRequestTime(requestTime);
        offlineSync.setStatus(status);
        return offlineSync;
    }

    /**
     * Get offline sync log For Test Data
     *
     * @param requestData - Request Data
     * @return OfflineSyncLog
     */
    public static OfflineSyncLog getOfflineSyncLog(Map<String, Object> requestData) {
        OfflineSyncLog offlineSyncLog = new OfflineSyncLog();
        offlineSyncLog.setStatus(Constants.IN_PROGRESS);
        offlineSyncLog.setRequestData(requestData);
        return offlineSyncLog;
    }

    /**
     * Get message headers For Test Data
     *
     * @param trackId - Track ID
     * @return MessageHeaders
     */
    public static MessageHeaders getMessageHeader(Long trackId) {
        Map<String, Object> headerParams = new HashMap<>();
        headerParams.put(Constants.FIELD_TRACE_ID, trackId);
        headerParams.put(Constants.FIELD_MESSAGE_GROUP_ID, TestConstants.ONE);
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
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        objectMapper.setDateFormat(new StdDateFormat());
        return objectMapper.convertValue(data, new TypeReference<>() {
        });
    }

    /**
     * Convert non-null fields to Hashmap
     *
     * @param data - Object data
     * @return String
     */
    public static Map<String, Object> convertNonNullFieldsToHashMap(Object data) {
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
        objectMapper.setDateFormat(new StdDateFormat());
        return objectMapper.convertValue(data, new TypeReference<>() {
        });
    }

    /**
     * Get FollowUpDTO for TestData
     *
     * @return FollowUpDTO data
     */
    public static FollowUpDTO getFollowUp() {
        FollowUpDTO followUpDTO = new FollowUpDTO();
        followUpDTO.setAttempts(TestConstants.ONE);
        followUpDTO.setCurrentPatientStatus(TestConstants.REFERRED);
        followUpDTO.setFollowUpDetails(getFollowUpDetailDTO());
        followUpDTO.setEncounterDate(new Date());
        followUpDTO.setEncounterId(TestConstants.STRING_ONE);
        followUpDTO.setEncounterType(TestConstants.ICCM);
        followUpDTO.setHouseholdId(TestConstants.STRING_ONE);
        followUpDTO.setId(TestConstants.ONE);
        followUpDTO.setIsCompleted(Boolean.TRUE);
        followUpDTO.setMemberId(TestConstants.STRING_ONE);
        followUpDTO.setNextVisitDate(new Date());
        followUpDTO.setPatientId(TestConstants.STRING_ONE);
        followUpDTO.setProvenance(getProvenance());
        followUpDTO.setPatientStatus(TestConstants.ON_TREATMENT);
        followUpDTO.setReason(TestConstants.MALARIA);
        followUpDTO.setReferredSiteId(TestConstants.STRING_ONE);
        followUpDTO.setSuccessfulAttempts(1);
        followUpDTO.setType(AppointmentType.HH_VISIT);
        followUpDTO.setVillageId(String.valueOf(Constants.ONE));
        return followUpDTO;
    }

    /**
     * Get ProvenanceDTO for TestData
     *
     * @return ProvenanceDTO data
     */
    public static ProvenanceDTO getProvenance() {
        ProvenanceDTO provenanceDTO = new ProvenanceDTO();
        provenanceDTO.setModifiedDate(getFixedDate());
        provenanceDTO.setUserId(TestConstants.STRING_ONE);
        provenanceDTO.setOrganizationId(TestConstants.STRING_ONE);
        return provenanceDTO;
    }

    /**
     * Get fixed calender date
     *
     * @return Date
     */
    public static Date getFixedDate() {
        Calendar calendar = Calendar.getInstance();
        calendar.set(2024, Calendar.JUNE, Constants.ONE, Constants.ONE, Constants.ONE, Constants.ONE);
        calendar.set(Calendar.MILLISECOND, 100);
        return calendar.getTime();
    }

    public static String getProvenanceString() {
        return "{\"userId\":\"1\",\"organizationId\":\"1\",\"modifiedDate\":\"2021-09-01T00:00:00.000+00:00\"}";
    }

    /**
     * Get FollowUpDetailDTO List  for TestData
     *
     * @return FollowUpDetailDTO list data
     */
    public static List<FollowUpDetailDTO> getFollowUpDetailDTO() {
        List<FollowUpDetailDTO> followUpDetailDTOS = new ArrayList<>();
        FollowUpDetailDTO followUpDetailDTO = new FollowUpDetailDTO();
        followUpDetailDTO.setAttempts(TestConstants.ONE);
        followUpDetailDTO.setCallDate(new Date());
        followUpDetailDTO.setPatientStatus(TestConstants.REFERRED);
        followUpDetailDTO.setStatus(CallStatus.SUCCESSFUL);
        followUpDetailDTOS.add(followUpDetailDTO);
        return followUpDetailDTOS;
    }


    /**
     * Get HouseholdMemberSequenceDTO Member for TestData
     *
     * @return HouseholdMemberSequenceDTO data
     */
    public static HouseholdMemberSequenceDTO getHouseholdMemberSequenceDTO() {
        HouseholdMemberSequenceDTO householdMemberSequenceDTO = new HouseholdMemberSequenceDTO();
        householdMemberSequenceDTO.setChiefdomCode(TestConstants.STRING_ONE);
        householdMemberSequenceDTO.setSequence(TestConstants.ONE);
        householdMemberSequenceDTO.setUserId(TestConstants.STRING_ONE);
        householdMemberSequenceDTO.setVillageCode(TestConstants.STRING_ONE);
        return householdMemberSequenceDTO;
    }

    /**
     * Get FollowUpCriteria for TestData
     *
     * @return FollowUpCriteria data
     */
    public static FollowUpCriteria getFollowUpCriteria() {
        FollowUpCriteria followUpCriteria = new FollowUpCriteria();
        followUpCriteria.setMalaria(TestConstants.INT_ONE);
        followUpCriteria.setPneumonia(TestConstants.INT_ONE);
        followUpCriteria.setDiarrhea(TestConstants.INT_ONE);
        followUpCriteria.setMuac(TestConstants.INT_ONE);
        followUpCriteria.setEscalation(TestConstants.INT_ONE);
        followUpCriteria.setAncVisit(TestConstants.INT_ONE);
        followUpCriteria.setReferral(TestConstants.INT_ONE);
        followUpCriteria.setPncVisit(TestConstants.INT_ONE);
        followUpCriteria.setChildVisit(TestConstants.INT_ONE);
        followUpCriteria.setSuccessfulAttempts(TestConstants.INT_ONE);
        followUpCriteria.setUnsuccessfulAttempts(TestConstants.INT_ZERO);
        return followUpCriteria;
    }

    /**
     * Get PregnancyInfo for TestData
     *
     * @return PregnancyInfo data
     */
    public static PregnancyInfo getPregnancyInfo() {
        Date date = new Date();
        PregnancyInfo pregnancyInfo = new PregnancyInfo();
        pregnancyInfo.setHouseholdMemberId(TestConstants.STRING_ONE);
        pregnancyInfo.setAncVisitNo(TestConstants.INT_ONE);
        pregnancyInfo.setLastMenstrualPeriod(date);
        pregnancyInfo.setEstimatedDeliveryDate(date);
        pregnancyInfo.setNoOfNeonates(TestConstants.INT_ONE);
        pregnancyInfo.setChildVisitNo(TestConstants.INT_ONE);
        pregnancyInfo.setDateOfDelivery(date);
        return pregnancyInfo;
    }

    /**
     * Get Mocked Signature File
     *
     * @return MockMultipartFile
     */
    public static MockMultipartFile getMockedSignatureFile() {
        return new MockMultipartFile(
                "signatureFiles",
                "signature.jpeg",
                "text/plain",
                "Sample Signature Data".getBytes()
        );
    }

    public static AncResultDTO getAncResultDTO() {
        AncResultDTO ancResultDTO = new AncResultDTO();
        ancResultDTO.setMemberId(TestConstants.MEMBER_ID);
        ancResultDTO.setPatientId(TestConstants.PATIENT_ID);
        ancResultDTO.setSmartAncContactDetails(TestConstants.IS_SMART_ANC);
        return ancResultDTO;
    }
}
