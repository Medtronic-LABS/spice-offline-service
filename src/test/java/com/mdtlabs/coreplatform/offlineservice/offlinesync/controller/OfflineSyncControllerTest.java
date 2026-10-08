package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import com.mdtlabs.coreplatform.commonservice.common.SuccessMessage;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.VillageDTO;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.AdminServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HealthFacilityDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberReferenceDataDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.ReferenceIdsRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.message.SuccessResponse;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;
import jakarta.servlet.http.HttpServletResponse;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.core.io.InputStreamResource;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.zip.GZIPOutputStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * <p>
 * OfflineSyncControllerTest class used to test all possible positive
 * and negative cases for all methods and conditions used in OfflineSyncControllerTest class.
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class OfflineSyncControllerTest {

    @InjectMocks
    OfflineSyncController offlineSyncController;

    @Mock
    OfflineSyncService offlineSyncService;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private AdminServiceApiInterface adminServiceApiInterface;

    @AfterEach
    void clearUserContext() {
        UserContextHolder.clear();
    }

    @Test
    void createOfflineSync() {
        //given
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, Constants.NON_COMMUNITY);
        request.put(Constants.HOUSEHOLDS, List.of(TestDataProvider.convertToHashMap(TestDataProvider.getHouseholdData())));

        //when
        doNothing().when(offlineSyncService).createOfflineSync(request);

        //then
        SuccessResponse<Boolean> actualResponse = offlineSyncController.createOfflineSync(request);
        Assertions.assertEquals(HttpStatus.SC_CREATED, actualResponse.getStatusCode().value());
    }

    @Test
    void createOfflineSync_nullVillageIdOnNestedAssessment_skipsOnlyThatRecordAndStampsSiblings() {
        //given - UHIS-2703: a null villageId on a nested assessment used to throw a NumberFormatException
        //that aborted organization-stamping for every household member processed after it.
        UserContextDTO userContext = new UserContextDTO();
        userContext.setId(1L);
        userContext.setOrganizationIds(Set.of(10L));
        UserContextHolder.setUserDto(userContext);

        HealthFacilityDTO healthFacility = new HealthFacilityDTO();
        healthFacility.setFhirId("facility-fhir-1");
        VillageDTO village = new VillageDTO();
        village.setId(100L);
        healthFacility.setLinkedVillages(List.of(village));
        when(adminServiceApiInterface.getFacilityByTenants(any(), any(), any())).thenReturn(List.of(healthFacility));

        Map<String, Object> assessmentProvenance = new HashMap<>();
        Map<String, Object> assessmentEncounter = new HashMap<>();
        assessmentEncounter.put(Constants.PROVENANCE, assessmentProvenance);
        Map<String, Object> assessmentWithNullVillageId = new HashMap<>();
        assessmentWithNullVillageId.put(Constants.REFERENCE_ID, "assessment-ref-1");
        assessmentWithNullVillageId.put(Constants.VILLAGE_ID, null);
        assessmentWithNullVillageId.put(Constants.ENCOUNTER, assessmentEncounter);

        Map<String, Object> member1Provenance = new HashMap<>();
        member1Provenance.put(Constants.SPICE_USER_ID, 1L);
        Map<String, Object> member1 = new HashMap<>();
        member1.put(Constants.REFERENCE_ID, "member-ref-1");
        member1.put(Constants.VILLAGE_ID, 100L);
        member1.put(Constants.PROVENANCE, member1Provenance);
        member1.put(Constants.ASSESSMENTS, List.of(assessmentWithNullVillageId));

        Map<String, Object> member2Provenance = new HashMap<>();
        member2Provenance.put(Constants.SPICE_USER_ID, 1L);
        Map<String, Object> member2 = new HashMap<>();
        member2.put(Constants.REFERENCE_ID, "member-ref-2");
        member2.put(Constants.VILLAGE_ID, 100L);
        member2.put(Constants.PROVENANCE, member2Provenance);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.HOUSEHOLD_MEMBERS, new ArrayList<>(List.of(member1, member2)));
        doNothing().when(offlineSyncService).createOfflineSync(any());

        //when
        SuccessResponse<Boolean> actualResponse = offlineSyncController.createOfflineSync(request);

        //then - no exception propagates, member1 (processed before the bad nested assessment) is still
        //stamped, the bad assessment itself is left unstamped, and member2 (processed after it in the
        //same forEach) is still stamped instead of being silently skipped.
        Assertions.assertEquals(HttpStatus.SC_CREATED, actualResponse.getStatusCode().value());
        Assertions.assertEquals("facility-fhir-1", member1Provenance.get(Constants.ORGANIZATION_ID));
        Assertions.assertNull(assessmentProvenance.get(Constants.ORGANIZATION_ID));
        Assertions.assertEquals("facility-fhir-1", member2Provenance.get(Constants.ORGANIZATION_ID));
    }

    @Test
    void createOfflineSync_nullSpiceUserIdOnFirstRecord_doesNotThrowAndFallsBackGracefully() {
        //given - UHIS-2703 item 5: getProvenanceUserId() reuses the same unguarded parser on the first
        //record's spiceUserId, before any per-record stamping runs; a null there used to abort the whole
        //request's organization-stamping immediately.
        UserContextDTO userContext = new UserContextDTO();
        userContext.setId(1L);
        userContext.setOrganizationIds(Set.of(10L));
        UserContextHolder.setUserDto(userContext);

        when(offlineSyncService.getOrganizationIdsBasedOnUserId(null)).thenReturn(List.of());
        when(adminServiceApiInterface.getFacilityByTenants(any(), any(), any())).thenReturn(List.of());

        Map<String, Object> memberProvenance = new HashMap<>();
        memberProvenance.put(Constants.SPICE_USER_ID, null);
        Map<String, Object> member = new HashMap<>();
        member.put(Constants.REFERENCE_ID, "member-ref-1");
        member.put(Constants.VILLAGE_ID, 100L);
        member.put(Constants.PROVENANCE, memberProvenance);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(member));
        doNothing().when(offlineSyncService).createOfflineSync(any());

        //when
        SuccessResponse<Boolean> actualResponse = offlineSyncController.createOfflineSync(request);

        //then - falls back to the null-safe organizationId lookup instead of throwing before it is reached
        Assertions.assertEquals(HttpStatus.SC_CREATED, actualResponse.getStatusCode().value());
        verify(offlineSyncService).getOrganizationIdsBasedOnUserId(null);
    }

    @Test
    void generateResponse() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);

        //when
        doNothing().when(offlineSyncService).generateResponse(request);

        //then
        SuccessResponse<Boolean> actualResponse = offlineSyncController.createResponse(request);
        Assertions.assertEquals(HttpStatus.SC_CREATED, actualResponse.getStatusCode().value());
    }

    @Test
    void getOfflineSyncStatusList() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        List<OfflineSyncDTO> offlineSyncList = List.of(TestDataProvider.getOfflineSyncDTO());
        ResponseListDTO<OfflineSyncDTO> responseList = new ResponseListDTO();
        responseList.setData(offlineSyncList);
        responseList.setTotalCount(Long.valueOf(offlineSyncList.size()));

        //when
        when(offlineSyncService.getOfflineSyncStatusList(request)).thenReturn(responseList);

        //then
        SuccessResponse<OfflineSyncDTO> actualResponse = offlineSyncController.getOfflineSyncStatusList(request);
        SuccessMessage actualResponseMessage = (SuccessMessage) actualResponse.getBody();
        Assertions.assertEquals(HttpStatus.SC_OK, actualResponse.getStatusCode().value());
        Assertions.assertEquals(responseList.getData(), actualResponseMessage.getEntityList());
        Assertions.assertEquals(responseList.getTotalCount(), actualResponseMessage.getTotalCount());
    }

    @Test
    void getJsonFile() {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        FileDTO file = TestDataProvider.getFile();
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();

        //when
        when(offlineSyncService.getJsonFile(request)).thenReturn(file);

        //then
        InputStreamResource actualResponse = offlineSyncController.getFile(httpServletResponse, request);
        Assertions.assertNotNull(actualResponse);
    }

    @Test
    void fetchSyncedData() throws IOException, ExecutionException, InterruptedException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();
        OfflineSyncResponseDTO payload = new OfflineSyncResponseDTO();
        when(offlineSyncService.fetchSyncedData(request)).thenReturn(payload);
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.fetchSyncedData(httpServletResponse, request);
        verify(offlineSyncService, atLeastOnce()).fetchSyncedData(request);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    /**
     * A pre-generated slice must reach the client as the stored bytes, not be deserialized and
     * re-encoded - re-gzipping a payload this size would give back much of the latency
     * pre-generation exists to remove.
     */
    @Test
    void streamsPreGeneratedSliceWithoutReSerializing() throws IOException {
        //given
        RequestDTO request = new RequestDTO();
        MockHttpServletResponse httpServletResponse = new MockHttpServletResponse();
        byte[] gzippedPayload = gzip("{\"pregnancyInfos\":[],\"lastSyncTime\":\"2026-09-10T02:00:00.000+00:00\"}");
        when(offlineSyncService.fetchSyncedPregnancyInfo(request))
                .thenReturn(SyncResponsePayload.ofGzippedStream(new ByteArrayInputStream(gzippedPayload)));

        //then
        offlineSyncController.fetchSyncedPregnancyInfo(httpServletResponse, request);

        Assertions.assertArrayEquals(gzippedPayload, httpServletResponse.getContentAsByteArray());
        Assertions.assertEquals(Constants.GZIP, httpServletResponse.getHeader(Constants.CONTENT_ENCODING_HEADER));
        verifyNoInteractions(objectMapper);
    }

    private byte[] gzip(String content) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(outputStream)) {
            gzipOutputStream.write(content.getBytes(StandardCharsets.UTF_8));
        }
        return outputStream.toByteArray();
    }

    @Test
    void fetchSyncedHouseholds() throws IOException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();
        OfflineSyncResponseDTO payload = new OfflineSyncResponseDTO();
        when(offlineSyncService.fetchSyncedHouseholds(request)).thenReturn(SyncResponsePayload.ofData(payload));
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.fetchSyncedHouseholds(httpServletResponse, request);
        verify(offlineSyncService).fetchSyncedHouseholds(request);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    @Test
    void fetchSyncedMembers() throws IOException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();
        OfflineSyncResponseDTO payload = new OfflineSyncResponseDTO();
        when(offlineSyncService.fetchSyncedMembers(request)).thenReturn(SyncResponsePayload.ofData(payload));
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.fetchSyncedMembers(httpServletResponse, request);
        verify(offlineSyncService).fetchSyncedMembers(request);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    @Test
    void fetchSyncedPregnancyInfo() throws IOException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();
        OfflineSyncResponseDTO payload = new OfflineSyncResponseDTO();
        when(offlineSyncService.fetchSyncedPregnancyInfo(request)).thenReturn(SyncResponsePayload.ofData(payload));
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.fetchSyncedPregnancyInfo(httpServletResponse, request);
        verify(offlineSyncService).fetchSyncedPregnancyInfo(request);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    @Test
    void fetchSyncedFollowUps() throws IOException {
        //given
        RequestDTO request = new RequestDTO();
        request.setRequestId(TestConstants.REQUEST_ID);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();
        OfflineSyncResponseDTO payload = new OfflineSyncResponseDTO();
        when(offlineSyncService.fetchSyncedFollowUps(request)).thenReturn(SyncResponsePayload.ofData(payload));
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.fetchSyncedFollowUps(httpServletResponse, request);
        verify(offlineSyncService).fetchSyncedFollowUps(request);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    @Test
    void getMemberAssessmentHistory() throws IOException {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1", "2"));
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("member-1");
        List<AssessmentHistoryItemDTO> payload = List.of(item);
        HttpServletResponse httpServletResponse = new MockHttpServletResponse();

        //when
        when(offlineSyncService.getMemberAssessmentHistory(requestDTO))
                .thenReturn(SyncResponsePayload.ofData(payload));
        doNothing().when(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));

        //then
        offlineSyncController.getMemberAssessmentHistory(httpServletResponse, requestDTO);
        verify(offlineSyncService).getMemberAssessmentHistory(requestDTO);
        verify(objectMapper).writeValue(any(GZIPOutputStream.class), eq(payload));
    }

    @Test
    void getHhDataByReferenceIds() {
        //given
        ReferenceIdsRequestDTO request = new ReferenceIdsRequestDTO();
        request.setReferenceIds(List.of("HM-REF-1001", "HM-REF-1002"));
        HouseholdMemberReferenceDataDTO row = new HouseholdMemberReferenceDataDTO();
        row.setReferenceId("HM-REF-1001");
        row.setHouseholdReferenceId("HH-REF-9001");
        row.setMemberId("member-fhir-1");
        row.setHouseholdId("household-fhir-1");

        //when
        when(offlineSyncService.getHhDataByReferenceIds(request.getReferenceIds())).thenReturn(List.of(row));

        //then
        List<HouseholdMemberReferenceDataDTO> response = offlineSyncController.getHhDataByReferenceIds(request);
        Assertions.assertNotNull(response);
        Assertions.assertFalse(response.isEmpty());
        Assertions.assertEquals("HM-REF-1001", response.get(0).getReferenceId());
        verify(offlineSyncService, times(1)).getHhDataByReferenceIds(List.of("HM-REF-1001", "HM-REF-1002"));
    }

    @Test
    void getHhDataByReferenceIdsReturnsHouseholdOnlyShape() {
        ReferenceIdsRequestDTO request = new ReferenceIdsRequestDTO();
        request.setReferenceIds(List.of("HH-REF-9001"));
        HouseholdMemberReferenceDataDTO row = new HouseholdMemberReferenceDataDTO();
        row.setReferenceId("HH-REF-9001");
        row.setHouseholdReferenceId("HH-REF-9001");
        row.setMemberId(null);
        row.setHouseholdId("fhir-household-456");

        when(offlineSyncService.getHhDataByReferenceIds(request.getReferenceIds())).thenReturn(List.of(row));

        List<HouseholdMemberReferenceDataDTO> response = offlineSyncController.getHhDataByReferenceIds(request);

        Assertions.assertEquals(1, response.size());
        Assertions.assertEquals("HH-REF-9001", response.get(0).getReferenceId());
        Assertions.assertEquals("HH-REF-9001", response.get(0).getHouseholdReferenceId());
        Assertions.assertNull(response.get(0).getMemberId());
        Assertions.assertEquals("fhir-household-456", response.get(0).getHouseholdId());
        verify(offlineSyncService, times(1)).getHhDataByReferenceIds(List.of("HH-REF-9001"));
    }

    @Test
    void getHhDataByReferenceIdsMixedValidAndUnknownPreservesOrder() {
        ReferenceIdsRequestDTO request = new ReferenceIdsRequestDTO();
        request.setReferenceIds(List.of("HM-OK", "UNKNOWN-ID", "HH-OK"));

        HouseholdMemberReferenceDataDTO member = new HouseholdMemberReferenceDataDTO();
        member.setReferenceId("HM-OK");
        member.setHouseholdReferenceId("HH-X");
        member.setMemberId("m-x");
        member.setHouseholdId("h-x");

        HouseholdMemberReferenceDataDTO missing = new HouseholdMemberReferenceDataDTO();
        missing.setReferenceId("UNKNOWN-ID");
        missing.setHouseholdReferenceId(null);
        missing.setMemberId(null);
        missing.setHouseholdId(null);

        HouseholdMemberReferenceDataDTO household = new HouseholdMemberReferenceDataDTO();
        household.setReferenceId("HH-OK");
        household.setHouseholdReferenceId("HH-OK");
        household.setMemberId(null);
        household.setHouseholdId("h-y");

        when(offlineSyncService.getHhDataByReferenceIds(request.getReferenceIds()))
                .thenReturn(List.of(member, missing, household));

        List<HouseholdMemberReferenceDataDTO> response = offlineSyncController.getHhDataByReferenceIds(request);

        Assertions.assertEquals(3, response.size());
        Assertions.assertNull(response.get(1).getMemberId());
        Assertions.assertNull(response.get(1).getHouseholdId());
        verify(offlineSyncService, times(1)).getHhDataByReferenceIds(
                List.of("HM-OK", "UNKNOWN-ID", "HH-OK"));
    }
}
