package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.commonservice.common.CommonUtil;
import com.mdtlabs.coreplatform.commonservice.common.SuccessMessage;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.OfflineSyncLogDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.SearchRequestDTO;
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
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSyncLog;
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
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.core.io.InputStreamResource;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.zip.GZIPOutputStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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

    @Test
    void uploadSignatures() throws JsonProcessingException {
        //given
        List<MultipartFile> signatureFiles = List.of(TestDataProvider.getMockedSignatureFile());
        String provenanceRequest = TestDataProvider.getProvenanceString();
        doNothing().when(offlineSyncService).uploadSignatures(any(), any());

        //then
        SuccessResponse<Boolean> actualResponse = offlineSyncController.uploadSignatures(provenanceRequest, signatureFiles);
        Assertions.assertEquals(HttpStatus.SC_OK, actualResponse.getStatusCode().value());
        verify(offlineSyncService).uploadSignatures(any(), any());
    }

    @Test
    void getMemberAssessmentHistory() {
        //given
        RequestDTO requestDTO = new RequestDTO();
        requestDTO.setVillageIds(List.of("1", "2"));
        AssessmentHistoryItemDTO item = new AssessmentHistoryItemDTO();
        item.setHouseholdMemberId("member-1");

        //when
        when(offlineSyncService.getMemberAssessmentHistory(requestDTO)).thenReturn(List.of(item));

        //then
        List<AssessmentHistoryItemDTO> response = offlineSyncController.getMemberAssessmentHistory(requestDTO);
        Assertions.assertNotNull(response);
        Assertions.assertFalse(response.isEmpty());
        Assertions.assertEquals("member-1", response.get(0).getHouseholdMemberId());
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

    @Test
    void saveOfflineSyncLog() {
        OfflineSyncLogDTO dto = new OfflineSyncLogDTO();
        when(offlineSyncService.saveOfflineSyncLog(dto)).thenReturn(Boolean.TRUE);
        Assertions.assertTrue(offlineSyncController.saveOfflineSyncLog(dto));
        verify(offlineSyncService).saveOfflineSyncLog(dto);
    }

    @Test
    void fetchUserOfflineSyncDetailsReturnsLastSyncDate() {
        SearchRequestDTO requestDTO = new SearchRequestDTO();
        requestDTO.setUserId(42L);
        OfflineSyncLog log = new OfflineSyncLog();
        Date created = new Date();
        log.setCreatedAt(created);
        when(offlineSyncService.fetchUserOfflineSyncDetails(42L)).thenReturn(log);

        Map<String, Date> response = offlineSyncController.fetchUserOfflineSyncDetails(requestDTO);

        Assertions.assertEquals(created, response.get(Constants.LAST_SYNC_DATE));
        verify(offlineSyncService).fetchUserOfflineSyncDetails(42L);
    }

    @Test
    void fetchUserOfflineSyncDetailsReturnsNullWhenNoLog() {
        SearchRequestDTO requestDTO = new SearchRequestDTO();
        requestDTO.setUserId(99L);
        when(offlineSyncService.fetchUserOfflineSyncDetails(99L)).thenReturn(null);

        Map<String, Date> response = offlineSyncController.fetchUserOfflineSyncDetails(requestDTO);

        Assertions.assertTrue(response.containsKey(Constants.LAST_SYNC_DATE));
        Assertions.assertNull(response.get(Constants.LAST_SYNC_DATE));
    }

    @Test
    void createOfflineSyncCommunityAppEnrichesOrganizationOnHousehold() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(55L);
        ctx.setOrganizationIds(Set.of(10L));
        UserContextHolder.setUserDto(ctx);

        Map<String, Object> provenance = new HashMap<>();
        provenance.put(Constants.SPICE_USER_ID, 55L);
        Map<String, Object> household = new HashMap<>();
        household.put(Constants.VILLAGE_ID, 200L);
        household.put(Constants.PROVENANCE, provenance);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, "COMMUNITY");
        request.put(Constants.HOUSEHOLDS, List.of(household));

        VillageDTO village = new VillageDTO();
        village.setId(200L);
        HealthFacilityDTO facility = new HealthFacilityDTO();
        facility.setFhirId("Organization/facility-1");
        facility.setLinkedVillages(List.of(village));

        try (MockedStatic<CommonUtil> commonUtil = mockStatic(CommonUtil.class)) {
            commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            when(offlineSyncService.getAccessToken()).thenReturn(TestConstants.TOKEN);
            when(adminServiceApiInterface.getFacilityByTenants(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    eq(List.of(10L)))).thenReturn(List.of(facility));
            doNothing().when(offlineSyncService).createOfflineSync(request);

            SuccessResponse<Boolean> response = offlineSyncController.createOfflineSync(request);

            Assertions.assertEquals(HttpStatus.SC_CREATED, response.getStatusCode().value());
            Assertions.assertEquals("Organization/facility-1", provenance.get(Constants.ORGANIZATION_ID));
        }
        verify(offlineSyncService).createOfflineSync(request);
    }

    @Test
    void createOfflineSyncCommunityAppUsesServiceWhenProvenanceUserDiffersFromContext() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(1L);
        ctx.setOrganizationIds(Set.of(9L));
        UserContextHolder.setUserDto(ctx);

        Map<String, Object> encounterProv = new HashMap<>();
        encounterProv.put(Constants.SPICE_USER_ID, 77L);
        Map<String, Object> encounter = new HashMap<>();
        encounter.put(Constants.PROVENANCE, encounterProv);
        Map<String, Object> assessment = new HashMap<>();
        assessment.put(Constants.VILLAGE_ID, "300");
        assessment.put(Constants.ENCOUNTER, encounter);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, "COMMUNITY");
        request.put(Constants.ASSESSMENTS, List.of(assessment));

        VillageDTO village = new VillageDTO();
        village.setId(300L);
        HealthFacilityDTO facility = new HealthFacilityDTO();
        facility.setFhirId("Organization/facility-2");
        facility.setLinkedVillages(List.of(village));

        try (MockedStatic<CommonUtil> commonUtil = mockStatic(CommonUtil.class)) {
            commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            when(offlineSyncService.getOrganizationIdsBasedOnUserId(77L)).thenReturn(List.of(5L));
            when(offlineSyncService.getAccessToken()).thenReturn(TestConstants.TOKEN);
            when(adminServiceApiInterface.getFacilityByTenants(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    eq(List.of(5L)))).thenReturn(List.of(facility));
            doNothing().when(offlineSyncService).createOfflineSync(request);

            offlineSyncController.createOfflineSync(request);

            Assertions.assertEquals("Organization/facility-2", encounterProv.get(Constants.ORGANIZATION_ID));
        }
    }

    @Test
    void createOfflineSyncCommunityAppSwallowsAdminErrorsAndStillCreates() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(2L);
        ctx.setOrganizationIds(Set.of(1L));
        UserContextHolder.setUserDto(ctx);

        Map<String, Object> provenance = new HashMap<>();
        provenance.put(Constants.SPICE_USER_ID, 2L);
        Map<String, Object> household = new HashMap<>();
        household.put(Constants.VILLAGE_ID, 1L);
        household.put(Constants.PROVENANCE, provenance);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, "COMMUNITY");
        request.put(Constants.HOUSEHOLDS, List.of(household));

        try (MockedStatic<CommonUtil> commonUtil = mockStatic(CommonUtil.class)) {
            commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            when(offlineSyncService.getAccessToken()).thenReturn(TestConstants.TOKEN);
            when(adminServiceApiInterface.getFacilityByTenants(any(), any(), anyList()))
                    .thenThrow(new RuntimeException("admin unavailable"));
            doNothing().when(offlineSyncService).createOfflineSync(request);

            SuccessResponse<Boolean> response = offlineSyncController.createOfflineSync(request);
            Assertions.assertEquals(HttpStatus.SC_CREATED, response.getStatusCode().value());
        }
        verify(offlineSyncService).createOfflineSync(request);
    }

    @Test
    void createOfflineSyncCommunityAppUpdatesFollowUpProvenance() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(3L);
        ctx.setOrganizationIds(Set.of(11L));
        UserContextHolder.setUserDto(ctx);

        Map<String, Object> followProv = new HashMap<>();
        followProv.put(Constants.SPICE_USER_ID, 3L);
        Map<String, Object> followUp = new HashMap<>();
        followUp.put(Constants.VILLAGE_ID, 400L);
        followUp.put(Constants.PROVENANCE, followProv);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, "COMMUNITY");
        request.put(Constants.FOLLOW_UPS, List.of(followUp));

        VillageDTO village = new VillageDTO();
        village.setId(400L);
        HealthFacilityDTO facility = new HealthFacilityDTO();
        facility.setFhirId("Organization/facility-fu");
        facility.setLinkedVillages(List.of(village));

        try (MockedStatic<CommonUtil> commonUtil = mockStatic(CommonUtil.class)) {
            commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            when(offlineSyncService.getAccessToken()).thenReturn(TestConstants.TOKEN);
            when(adminServiceApiInterface.getFacilityByTenants(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    eq(List.of(11L)))).thenReturn(List.of(facility));
            doNothing().when(offlineSyncService).createOfflineSync(request);

            offlineSyncController.createOfflineSync(request);

            Assertions.assertEquals("Organization/facility-fu", followProv.get(Constants.ORGANIZATION_ID));
        }
    }

    @Test
    void createOfflineSyncCommunityAppUsesHouseholdMembersWhenHouseholdsAbsent() {
        UserContextDTO ctx = new UserContextDTO();
        ctx.setId(8L);
        ctx.setOrganizationIds(Set.of(12L));
        UserContextHolder.setUserDto(ctx);

        Map<String, Object> memberProv = new HashMap<>();
        memberProv.put(Constants.SPICE_USER_ID, 8L);
        Map<String, Object> member = new HashMap<>();
        member.put(Constants.VILLAGE_ID, 500L);
        member.put(Constants.PROVENANCE, memberProv);

        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, "COMMUNITY");
        request.put(Constants.HOUSEHOLD_MEMBERS, List.of(member));

        VillageDTO village = new VillageDTO();
        village.setId(500L);
        HealthFacilityDTO facility = new HealthFacilityDTO();
        facility.setFhirId("Organization/facility-mem");
        facility.setLinkedVillages(List.of(village));

        try (MockedStatic<CommonUtil> commonUtil = mockStatic(CommonUtil.class)) {
            commonUtil.when(CommonUtil::getClient).thenReturn(TestConstants.CLIENT);
            when(offlineSyncService.getAccessToken()).thenReturn(TestConstants.TOKEN);
            when(adminServiceApiInterface.getFacilityByTenants(eq(TestConstants.TOKEN), eq(TestConstants.CLIENT),
                    eq(List.of(12L)))).thenReturn(List.of(facility));
            doNothing().when(offlineSyncService).createOfflineSync(request);

            offlineSyncController.createOfflineSync(request);

            Assertions.assertEquals("Organization/facility-mem", memberProv.get(Constants.ORGANIZATION_ID));
        }
    }
}
