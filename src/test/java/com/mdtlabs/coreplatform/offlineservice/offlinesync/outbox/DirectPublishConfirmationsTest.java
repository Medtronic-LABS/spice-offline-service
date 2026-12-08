package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;

@ExtendWith(MockitoExtension.class)
class DirectPublishConfirmationsTest {

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private DirectPublishConfirmations confirmations;

    @BeforeEach
    void setUp() {
        confirmations = new DirectPublishConfirmations(redisTemplate);
    }

    @Test
    void isGuardedByTheReliabilityFlag() {
        assertTrue(DirectPublishConfirmations.class.isAnnotationPresent(ConditionalOnRabbitMqReliability.class));
    }

    @Test
    void markConfirmedSetsOneExpiringKeyPerRowInOnePipeline() {
        confirmations.markConfirmed(List.of(11L, 12L));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<SessionCallback<Object>> callback = ArgumentCaptor.forClass(SessionCallback.class);
        verify(redisTemplate).executePipelined(callback.capture());
        @SuppressWarnings("unchecked")
        RedisOperations<String, String> operations = mock(RedisOperations.class);
        when(operations.opsForValue()).thenReturn(valueOperations);

        callback.getValue().execute(operations);

        Duration ttl = Duration.ofMinutes(60 + 60 + Constants.DIRECT_PUBLISH_CONFIRMED_TTL_MARGIN_MINUTES);
        verify(valueOperations).set("offline:sync:direct:confirmed:11", Constants.DIRECT_PUBLISH_CONFIRMED_VALUE, ttl);
        verify(valueOperations).set("offline:sync:direct:confirmed:12", Constants.DIRECT_PUBLISH_CONFIRMED_VALUE, ttl);
    }

    @Test
    void markingNothingDoesNotTouchRedis() {
        confirmations.markConfirmed(List.of());
        confirmations.markConfirmed(null);

        verifyNoInteractions(redisTemplate);
    }

    @Test
    void aRedisFailureWhileRecordingReachesTheCaller() {
        when(redisTemplate.executePipelined(any(SessionCallback.class)))
                .thenThrow(new RedisConnectionFailureException("redis down"));

        List<Long> ids = List.of(1L);
        assertThrows(RedisConnectionFailureException.class, () -> confirmations.markConfirmed(ids));
    }

    @Test
    void confirmedAmongReturnsTheIdsThatHaveAMarker() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.multiGet(List.of("offline:sync:direct:confirmed:1", "offline:sync:direct:confirmed:2",
                "offline:sync:direct:confirmed:3"))).thenReturn(Arrays.asList("1", null, "1"));

        assertEquals(Set.of(1L, 3L), confirmations.confirmedAmong(List.of(1L, 2L, 3L)));
    }

    @Test
    void askingAboutNoRowsDoesNotTouchRedis() {
        assertEquals(Set.of(), confirmations.confirmedAmong(List.of()));
        assertEquals(Set.of(), confirmations.confirmedAmong(null));

        verifyNoInteractions(redisTemplate);
    }

    @Test
    void noAnswerFromRedisIsAnErrorNotAnEmptySet() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.multiGet(any())).thenReturn(null);

        List<Long> ids = List.of(1L);
        // An empty set would read as "nothing confirmed" and let the sweeper publish waiting rows again.
        assertThrows(IllegalStateException.class, () -> confirmations.confirmedAmong(ids));
    }

    @Test
    void aShortAnswerFromRedisIsAnError() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.multiGet(any())).thenReturn(List.of("1"));

        List<Long> ids = List.of(1L, 2L);
        assertThrows(IllegalStateException.class, () -> confirmations.confirmedAmong(ids));
    }

    @Test
    void theMarkerOutlivesTheSweeperWindowOfTheSlowerLane() {
        ReflectionTestUtils.setField(confirmations, "stuckMinutes", 10);
        ReflectionTestUtils.setField(confirmations, "migrationStuckMinutes", 60);
        ReflectionTestUtils.setField(confirmations, "noOutboxMaxAgeMinutes", 60);
        assertEquals(Duration.ofMinutes(125), confirmations.ttl());

        // A field lane slower than the migration lane, and a negative window treated as zero.
        ReflectionTestUtils.setField(confirmations, "stuckMinutes", 90);
        ReflectionTestUtils.setField(confirmations, "noOutboxMaxAgeMinutes", -5);
        assertEquals(Duration.ofMinutes(95), confirmations.ttl());
    }
}
