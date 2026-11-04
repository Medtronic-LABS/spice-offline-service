package com.mdtlabs.coreplatform.offlineservice.offlinesync.controller;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.mock.web.MockHttpServletResponse;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.commonservice.common.contexts.UserContextHolder;
import com.mdtlabs.coreplatform.commonservice.common.exception.ForbiddenException;
import com.mdtlabs.coreplatform.commonservice.common.exception.ServicesException;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResponseListDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ResyncDetailsDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.SearchRequestDTO;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.UserContextDTO;
import com.mdtlabs.coreplatform.offlineservice.apiinterface.AdminServiceApiInterface;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.SyncResponsePayload;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;

/**
 * UHIS-3301: the six fetch endpoints reject a user whose remote resync is frozen; uploads, status
 * polling and the user log stay open; the pre-sync invalidation endpoint delegates to the service.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class OfflineSyncControllerResyncTest {

    @InjectMocks
    private OfflineSyncController offlineSyncController;

    @Mock
    private OfflineSyncService offlineSyncService;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private AdminServiceApiInterface adminServiceApiInterface;

    @AfterEach
    void clearUserContext() {
        UserContextHolder.clear();
    }

    @FunctionalInterface
    private interface FetchCall {
        void invoke(OfflineSyncController controller, MockHttpServletResponse response, RequestDTO request) throws Exception;
    }

    private static Stream<Arguments> fetchEndpoints() {
        return Stream.of(
                Arguments.of("/fetch-synced-data", (FetchCall) OfflineSyncController::fetchSyncedData),
                Arguments.of("/households", (FetchCall) OfflineSyncController::fetchSyncedHouseholds),
                Arguments.of("/members", (FetchCall) OfflineSyncController::fetchSyncedMembers),
                Arguments.of("/pregnancy-info", (FetchCall) OfflineSyncController::fetchSyncedPregnancyInfo),
                Arguments.of("/follow-ups", (FetchCall) OfflineSyncController::fetchSyncedFollowUps),
                Arguments.of("/member-assessment-history", (FetchCall) OfflineSyncController::getMemberAssessmentHistory));
    }

    private static void setUser(Boolean frozen) {
        UserContextDTO user = new UserContextDTO();
        user.setId(42L);
        user.setUsername("sk-user");
        if (frozen != null) {
            ResyncDetailsDTO resyncDetails = new ResyncDetailsDTO();
            resyncDetails.setToken("token-1");
            resyncDetails.setScope("MEMBERS");
            resyncDetails.setFrozen(frozen);
            user.setResyncDetails(resyncDetails);
        }
        UserContextHolder.setUserDto(user);
    }

    private void stubFetches() throws Exception {
        SyncResponsePayload payload = SyncResponsePayload.ofData(new OfflineSyncResponseDTO());
        when(offlineSyncService.fetchSyncedData(any())).thenReturn(new OfflineSyncResponseDTO());
        when(offlineSyncService.fetchSyncedHouseholds(any())).thenReturn(payload);
        when(offlineSyncService.fetchSyncedMembers(any())).thenReturn(payload);
        when(offlineSyncService.fetchSyncedPregnancyInfo(any())).thenReturn(payload);
        when(offlineSyncService.fetchSyncedFollowUps(any())).thenReturn(payload);
        when(offlineSyncService.getMemberAssessmentHistory(any())).thenReturn(payload);
    }

    @ParameterizedTest(name = "{0} rejects a frozen user")
    @MethodSource("fetchEndpoints")
    void fetchRejectsFrozenUser(String endpoint, FetchCall call) {
        setUser(true);
        MockHttpServletResponse response = new MockHttpServletResponse();
        RequestDTO request = new RequestDTO();

        ServicesException exception = assertThrows(ForbiddenException.class,
                () -> call.invoke(offlineSyncController, response, request));

        assertEquals(Constants.RESYNC_FROZEN_ERROR_CODE, exception.getCode());
        verifyNoInteractions(offlineSyncService);
    }

    @ParameterizedTest(name = "{0} allows an unfrozen user")
    @MethodSource("fetchEndpoints")
    void fetchAllowsUnfrozenUser(String endpoint, FetchCall call) throws Exception {
        setUser(false);
        stubFetches();

        assertDoesNotThrow(() -> call.invoke(offlineSyncController, new MockHttpServletResponse(), new RequestDTO()));
    }

    @ParameterizedTest(name = "{0} allows a user without resync details")
    @MethodSource("fetchEndpoints")
    void fetchAllowsUserWithoutResyncDetails(String endpoint, FetchCall call) throws Exception {
        setUser(null);
        stubFetches();

        assertDoesNotThrow(() -> call.invoke(offlineSyncController, new MockHttpServletResponse(), new RequestDTO()));
    }

    @ParameterizedTest(name = "{0} allows a request without user context")
    @MethodSource("fetchEndpoints")
    void fetchAllowsRequestWithoutUserContext(String endpoint, FetchCall call) throws Exception {
        stubFetches();

        assertDoesNotThrow(() -> call.invoke(offlineSyncController, new MockHttpServletResponse(), new RequestDTO()));
    }

    @Test
    void createStaysOpenWhileFrozen() {
        setUser(true);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.APP_TYPE, Constants.NON_COMMUNITY);

        assertDoesNotThrow(() -> offlineSyncController.createOfflineSync(request));
        verify(offlineSyncService).createOfflineSync(request);
    }

    @Test
    void statusStaysOpenWhileFrozen() {
        setUser(true);
        RequestDTO request = new RequestDTO();
        ResponseListDTO<OfflineSyncDTO> responseList = new ResponseListDTO<>();
        responseList.setData(List.of());
        responseList.setTotalCount(0L);
        when(offlineSyncService.getOfflineSyncStatusList(request)).thenReturn(responseList);

        assertDoesNotThrow(() -> offlineSyncController.getOfflineSyncStatusList(request));
        verify(offlineSyncService).getOfflineSyncStatusList(request);
    }

    @Test
    void userLogStaysOpenWhileFrozen() {
        setUser(true);
        SearchRequestDTO request = new SearchRequestDTO();
        request.setUserId(42L);

        assertDoesNotThrow(() -> offlineSyncController.fetchUserOfflineSyncDetails(request));
        verify(offlineSyncService).fetchUserOfflineSyncDetails(42L);
    }

    @Test
    void invalidatePreSyncFilesDelegatesToService() {
        List<String> usernames = List.of("sk-user");
        when(offlineSyncService.invalidatePreSyncFiles(usernames)).thenReturn(3);

        assertEquals(3, offlineSyncController.invalidatePreSyncFiles(usernames));
    }
}
