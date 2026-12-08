package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;

/**
 * Remembers, in Redis, which offline sync rows were published directly and confirmed by the broker.
 *
 * <p>A confirmed direct publish writes no outbox row, and neither does a publish that was lost (the pod
 * died between commit and publish): both rows are InProgress with no outbox entry. Without this marker
 * {@link StuckOfflineSyncSweeper} could not tell them apart and would publish a message that is only
 * waiting in a backlogged queue a second time. The sweeper skips a row that has the marker and was never
 * claimed by a consumer.
 *
 * <p>Each key lives a little longer than the sweeper's no-outbox window (the longer lane stuck threshold
 * plus {@code app.outbox.sweeper.no-outbox-max-age-minutes}), after which the sweeper no longer looks at
 * the row anyway, so the keys clean themselves up.
 */
@Component
@ConditionalOnRabbitMqReliability
public class DirectPublishConfirmations {

    private final RedisTemplate<String, String> redisTemplate;

    @Value("${app.outbox.sweeper.stuck-minutes:10}")
    private int stuckMinutes = 10;

    @Value("${app.outbox.sweeper.migration-stuck-minutes:60}")
    private int migrationStuckMinutes = 60;

    @Value("${app.outbox.sweeper.no-outbox-max-age-minutes:60}")
    private int noOutboxMaxAgeMinutes = 60;

    public DirectPublishConfirmations(RedisTemplate<String, String> redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * Records that these rows' messages were confirmed by the broker, in one pipelined round trip.
     *
     * @throws DataAccessException when Redis cannot be written
     */
    public void markConfirmed(Collection<Long> offlineSyncIds) {
        if (Objects.isNull(offlineSyncIds) || offlineSyncIds.isEmpty()) {
            return;
        }
        Duration ttl = ttl();
        redisTemplate.executePipelined(new SessionCallback<Object>() {
            @Override
            @SuppressWarnings("unchecked")
            public <K, V> Object execute(RedisOperations<K, V> operations) {
                RedisOperations<String, String> strings = (RedisOperations<String, String>) operations;
                for (Long id : offlineSyncIds) {
                    strings.opsForValue().set(key(id), Constants.DIRECT_PUBLISH_CONFIRMED_VALUE, ttl);
                }
                return null;
            }
        });
    }

    /**
     * @return the ids among {@code offlineSyncIds} whose direct publish was confirmed
     * @throws DataAccessException   when Redis cannot be read
     * @throws IllegalStateException when Redis returns no answer for the lookup
     */
    public Set<Long> confirmedAmong(List<Long> offlineSyncIds) {
        Set<Long> confirmed = new HashSet<>();
        if (Objects.isNull(offlineSyncIds) || offlineSyncIds.isEmpty()) {
            return confirmed;
        }
        List<String> values = redisTemplate.opsForValue().multiGet(offlineSyncIds.stream()
                .map(DirectPublishConfirmations::key).toList());
        if (Objects.isNull(values) || values.size() != offlineSyncIds.size()) {
            throw new IllegalStateException(Constants.LOG_SWEEPER_CONFIRMATIONS_UNAVAILABLE);
        }
        for (int index = Constants.ZERO; index < offlineSyncIds.size(); index++) {
            if (Objects.nonNull(values.get(index))) {
                confirmed.add(offlineSyncIds.get(index));
            }
        }
        return confirmed;
    }

    /** How long a marker is kept: past the end of the sweeper's no-outbox window in either lane. */
    Duration ttl() {
        int window = Math.max(stuckMinutes, migrationStuckMinutes) + Math.max(noOutboxMaxAgeMinutes, Constants.ZERO);
        return Duration.ofMinutes((long) window + Constants.DIRECT_PUBLISH_CONFIRMED_TTL_MARGIN_MINUTES);
    }

    static String key(Long offlineSyncId) {
        return Constants.DIRECT_PUBLISH_CONFIRMED_KEY_PREFIX + offlineSyncId;
    }
}
