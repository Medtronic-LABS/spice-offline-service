package com.mdtlabs.coreplatform.offlineservice.offlinesync.scheduler;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncCandidate;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PreSyncOutcome;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.UserRepository;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.PreSyncCandidateProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.OfflineSyncService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class PreSyncSchedulerTest {

    @Mock
    private OfflineSyncService offlineSyncService;

    @Mock
    private UserRepository userRepository;

    @InjectMocks
    private PreSyncScheduler preSyncScheduler;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(preSyncScheduler, "pageSize", 2);
        ReflectionTestUtils.setField(preSyncScheduler, "concurrency", 2);
        ReflectionTestUtils.setField(preSyncScheduler, "usernamesFilter", "");
        ReflectionTestUtils.setField(preSyncScheduler, "interUserDelayMs", 0L);
    }

    @Test
    void generatesForEveryCandidateAcrossAllPages() {
        Pageable firstPage = PageRequest.of(0, 2);
        List<PreSyncCandidateProjection> pageOne = List.of(candidate(1L, "user-1"), candidate(2L, "user-2"));
        List<PreSyncCandidateProjection> pageTwo = List.of(candidate(3L, "user-3"));
        when(userRepository.findPreSyncCandidates(firstPage))
                .thenReturn(new PageImpl<>(pageOne, firstPage, 3));
        when(userRepository.findPreSyncCandidates(firstPage.next()))
                .thenReturn(new PageImpl<>(pageTwo, firstPage.next(), 3));
        when(offlineSyncService.refreshPreSyncFile(any())).thenReturn(PreSyncOutcome.MERGED);

        preSyncScheduler.generatePreSyncFiles();

        ArgumentCaptor<PreSyncCandidate> captor = ArgumentCaptor.forClass(PreSyncCandidate.class);
        verify(offlineSyncService, times(3)).refreshPreSyncFile(captor.capture());
        assertEquals(List.of("user-1", "user-2", "user-3"),
                captor.getAllValues().stream().map(PreSyncCandidate::username).sorted().toList());
    }

    /**
     * UHIS-3149: with an inter-user delay the run goes one user at a time, and its per-user
     * "waiting" / "generating" lines are DEBUG, not INFO.
     */
    @Test
    void serialRunWithDelayLogsPerUserLinesAtDebug() {
        ReflectionTestUtils.setField(preSyncScheduler, "interUserDelayMs", 1L);
        Pageable firstPage = PageRequest.of(0, 2);
        List<PreSyncCandidateProjection> users = List.of(candidate(1L, "user-1"), candidate(2L, "user-2"));
        when(userRepository.findPreSyncCandidates(firstPage)).thenReturn(new PageImpl<>(users, firstPage, 2));
        when(offlineSyncService.refreshPreSyncFile(any())).thenReturn(PreSyncOutcome.MERGED);

        try (MockedStatic<Logger> log = mockStatic(Logger.class)) {
            preSyncScheduler.generatePreSyncFiles();

            verify(offlineSyncService, times(2)).refreshPreSyncFile(any());
            log.verify(() -> Logger.logDebug("Pre-sync generating for user=user-1"));
            log.verify(() -> Logger.logDebug("Pre-sync generating for user=user-2"));
            log.verify(() -> Logger.logDebug("Pre-sync waiting 1ms before next user=user-2"));
            log.verify(() -> Logger.logInfo(argThat((String m) -> m != null && m.startsWith("Pre-sync generating"))),
                    never());
        }
    }

    /**
     * One user's payload failing says nothing about the rest, and a user left without a file simply
     * falls back to live assembly - so the run must carry on.
     */
    @Test
    void continuesRunWhenOneUserFails() {
        Pageable firstPage = PageRequest.of(0, 2);
        List<PreSyncCandidateProjection> page = List.of(candidate(1L, "user-1"), candidate(2L, "user-2"));
        when(userRepository.findPreSyncCandidates(firstPage))
                .thenReturn(new PageImpl<>(page, firstPage, 2));
        when(offlineSyncService.refreshPreSyncFile(any()))
                .thenThrow(new RuntimeException("downstream unavailable"))
                .thenReturn(PreSyncOutcome.MERGED);

        preSyncScheduler.generatePreSyncFiles();

        verify(offlineSyncService, times(2)).refreshPreSyncFile(any());
    }

    @Test
    void skipsCandidateWithoutVillages() {
        Pageable firstPage = PageRequest.of(0, 2);
        PreSyncCandidateProjection noVillages = mock(PreSyncCandidateProjection.class);
        when(noVillages.getUserId()).thenReturn(9L);
        when(noVillages.getUsername()).thenReturn("user-9");
        when(noVillages.getVillageIds()).thenReturn("");
        when(userRepository.findPreSyncCandidates(firstPage))
                .thenReturn(new PageImpl<>(List.of(noVillages), firstPage, 1));

        preSyncScheduler.generatePreSyncFiles();

        verify(offlineSyncService, times(0)).refreshPreSyncFile(any());
    }

    @Test
    void splitsVillageIdsAndPassesThroughRoleAndAppType() {
        Pageable firstPage = PageRequest.of(0, 2);
        PreSyncCandidateProjection projection = mock(PreSyncCandidateProjection.class);
        when(projection.getUserId()).thenReturn(7L);
        when(projection.getUsername()).thenReturn("user-7");
        when(projection.getVillageIds()).thenReturn("11,12,13");
        when(projection.getRoleName()).thenReturn("SHASTIYA_KORMI");
        when(projection.getAppType()).thenReturn("COMMUNITY");
        when(userRepository.findPreSyncCandidates(firstPage))
                .thenReturn(new PageImpl<>(List.of(projection), firstPage, 1));
        when(offlineSyncService.refreshPreSyncFile(any())).thenReturn(PreSyncOutcome.REBUILT);

        preSyncScheduler.generatePreSyncFiles();

        ArgumentCaptor<PreSyncCandidate> captor = ArgumentCaptor.forClass(PreSyncCandidate.class);
        verify(offlineSyncService).refreshPreSyncFile(captor.capture());
        PreSyncCandidate candidate = captor.getValue();
        assertEquals(List.of("11", "12", "13"), candidate.villageIds());
        assertEquals("SHASTIYA_KORMI", candidate.roleName());
        assertEquals("COMMUNITY", candidate.appType());
        assertEquals(7L, candidate.userId());
    }

    @Test
    void surviveRepositoryFailureWithoutThrowing() {
        when(userRepository.findPreSyncCandidates(any()))
                .thenThrow(new RuntimeException("database unavailable"));

        preSyncScheduler.generatePreSyncFiles();

        assertTrue(true, "run swallowed the failure rather than propagating out of the scheduled method");
    }

    private PreSyncCandidateProjection candidate(Long userId, String username) {
        PreSyncCandidateProjection projection = mock(PreSyncCandidateProjection.class);
        when(projection.getUserId()).thenReturn(userId);
        when(projection.getUsername()).thenReturn(username);
        when(projection.getVillageIds()).thenReturn("11");
        when(projection.getRoleName()).thenReturn("SHASTIYA_KORMI");
        when(projection.getAppType()).thenReturn("COMMUNITY");
        return projection;
    }

}
