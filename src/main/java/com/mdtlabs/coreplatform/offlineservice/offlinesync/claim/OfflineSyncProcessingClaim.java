package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Date;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.hibernate.Session;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.claim.ProcessingClaimState.ActiveClaim;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;

/**
 * Lease for the consumer that is processing one offline_sync row. The claim update is a single
 * statement, so two deliveries cannot both own a live lease. A crashed owner leaves the timestamp
 * behind; the next delivery takes it once the lease has passed. A live owner renews the timestamp
 * so a long message is not handed to a second consumer.
 */
@Service
@ConditionalOnRabbitMqReliability
public class OfflineSyncProcessingClaim {

    static final int DEFAULT_LEASE_MINUTES = 8;
    static final int DEFAULT_RENEW_SECONDS = 60;
    static final int DEFAULT_SWEEPER_STUCK_MINUTES = 10;

    /**
     * One statement. {@code leaseMinutes} is bound, and the cutoff uses the database clock.
     * {@code RETURNING} yields the new lease and the previous timestamp (null when the row was idle).
     */
    static final String CLAIM_SQL = """
            WITH previous AS (
                SELECT id, processing_started_at
                FROM offline_sync
                WHERE id = ?
                  AND status = ?
                  AND is_deleted = false
                  AND (processing_started_at IS NULL
                       OR processing_started_at < clock_timestamp() - (? * interval '1 minute'))
                FOR UPDATE
            )
            UPDATE offline_sync AS target
            SET processing_started_at = date_trunc('milliseconds', clock_timestamp())
            FROM previous
            WHERE target.id = previous.id
            RETURNING target.processing_started_at, previous.processing_started_at
            """;

    /**
     * Claim for a child row (Assessment / HouseholdMember / FollowUp) a consumer expands from its queued row.
     * Same single statement as {@link #CLAIM_SQL}, with one difference: a Failed child is claimable at once and
     * moves back to InProgress, because reprocessing a non-Success child is what the consumer has always done
     * and a Failed row is never mid-processing (the processor marks it Failed only when it gives up on it).
     * An InProgress child is claimable only while no live lease is on it.
     */
    static final String CLAIM_NESTED_SQL = """
            WITH previous AS (
                SELECT id, processing_started_at
                FROM offline_sync
                WHERE id = ?
                  AND is_deleted = false
                  AND (status = ?
                       OR (status = ?
                           AND (processing_started_at IS NULL
                                OR processing_started_at < clock_timestamp() - (? * interval '1 minute'))))
                FOR UPDATE
            )
            UPDATE offline_sync AS target
            SET status = ?,
                processing_started_at = date_trunc('milliseconds', clock_timestamp())
            FROM previous
            WHERE target.id = previous.id
            RETURNING target.processing_started_at, previous.processing_started_at
            """;

    static final String RENEW_SQL = """
            UPDATE offline_sync
            SET processing_started_at = date_trunc('milliseconds', clock_timestamp())
            WHERE id = ?
              AND status = ?
              AND is_deleted = false
              AND processing_started_at = ?
            RETURNING processing_started_at
            """;

    /** Renewal of a nested claim: ownership is the timestamp alone (see {@code ProcessingClaimState.LOCK_NESTED_SQL}). */
    static final String RENEW_NESTED_SQL = """
            UPDATE offline_sync
            SET processing_started_at = date_trunc('milliseconds', clock_timestamp())
            WHERE id = ?
              AND is_deleted = false
              AND processing_started_at = ?
            RETURNING processing_started_at
            """;

    static final String CLEAR_SQL = """
            UPDATE offline_sync
            SET processing_started_at = NULL
            WHERE id = ?
              AND status = ?
              AND processing_started_at = ?
            """;

    private final ProcessingClaimState claims;
    private final TransactionTemplate transactions;
    private ScheduledExecutorService renewals;

    @PersistenceContext
    private EntityManager entityManager;

    @Value("${app.outbox.processing.lease-minutes:8}")
    private int leaseMinutes = DEFAULT_LEASE_MINUTES;

    @Value("${app.outbox.processing.renew-seconds:60}")
    private int renewSeconds = DEFAULT_RENEW_SECONDS;

    @Value("${app.outbox.sweeper.stuck-minutes:10}")
    private int sweeperStuckMinutes = DEFAULT_SWEEPER_STUCK_MINUTES;

    public OfflineSyncProcessingClaim(ProcessingClaimState claims, PlatformTransactionManager transactionManager) {
        this.claims = claims;
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @PostConstruct
    void checkThresholds() {
        validateThresholds(leaseMinutes, renewSeconds, sweeperStuckMinutes);
    }

    @PreDestroy
    void shutdownRenewals() {
        if (renewals != null) {
            renewals.shutdownNow();
        }
    }

    /**
     * The lease has to expire before the sweeper will republish, and a renewal has to land before the lease expires.
     */
    static void validateThresholds(int leaseMinutes, int renewSeconds, int sweeperStuckMinutes) {
        if (leaseMinutes >= sweeperStuckMinutes) {
            throw new IllegalStateException("Processing lease must be shorter than the sweeper stuck threshold");
        }
        if (renewSeconds <= 0 || renewSeconds >= leaseMinutes * 60L) {
            throw new IllegalStateException("Processing lease renewal must be shorter than the lease");
        }
    }

    /**
     * Claims the row when it is InProgress and the lease is absent or already expired.
     * A stored FHIR id stays eligible: household creation can finish while member updates are still outstanding.
     */
    public Outcome claim(long offlineSyncId) {
        return transactions.execute(status -> claimInTransaction(offlineSyncId));
    }

    /**
     * Remembers this thread as the owner and renews the lease until {@link #stopTracking()} or {@link #release(long)}.
     */
    public void track(Outcome outcome) {
        hold(outcome.offlineSyncId(), outcome.ownedAt());
        ActiveClaim claim = claims.current();
        claim.renewal = scheduler().scheduleAtFixedRate(() -> renew(claim), renewSeconds, renewSeconds,
                TimeUnit.SECONDS);
    }

    /**
     * Binds an owner on this thread without starting renewal. Tests use this to impersonate a stale consumer.
     */
    public void hold(long offlineSyncId, Date ownedAt) {
        claims.hold(offlineSyncId, ownedAt);
    }

    /**
     * Clears the lease only when this thread still owns it. Returns 1 when the timestamp was removed.
     */
    public int release(long offlineSyncId) {
        ActiveClaim claim = claims.current();
        if (claim == null || claim.offlineSyncId != offlineSyncId) {
            return 0;
        }
        synchronized (claim.monitor) {
            if (claim.released) {
                return 1;
            }
            if (claim.releaseAttempted) {
                return 0;
            }
            claim.closed = true;
            claim.releaseAttempted = true;
            int rows = transactions.execute(status -> clearInTransaction(offlineSyncId, claim.ownedAt));
            claim.released = rows == 1;
            return rows;
        }
    }

    public void stopTracking() {
        claims.stop();
    }

    /**
     * Claims a child row for this thread, in addition to the queued row it is processing, and renews it like
     * {@link #track(Outcome)} does. While held, the flush guard rejects a write from a consumer that lost it.
     * A rejected outcome means another consumer holds a live lease on the row, or it is no longer processable.
     */
    public Outcome claimNested(long offlineSyncId) {
        Outcome outcome = transactions.execute(status -> claimNestedInTransaction(offlineSyncId));
        if (!outcome.acquired()) {
            return Outcome.rejected();
        }
        ActiveClaim claim = claims.holdNested(offlineSyncId, outcome.ownedAt());
        claim.renewal = scheduler().scheduleAtFixedRate(() -> renew(claim), renewSeconds, renewSeconds,
                TimeUnit.SECONDS);
        return outcome;
    }

    /**
     * Ends this thread's nested claim. With {@code releaseLease} (the child is still InProgress) the lease is
     * cleared when this thread still owns it, so the next delivery can claim the child at once; otherwise the
     * child reached Success / Failed and the timestamp stays, as on a queued row.
     *
     * @return 1 when the lease was cleared, otherwise 0
     */
    public int endNested(long offlineSyncId, boolean releaseLease) {
        ActiveClaim claim = claims.nested(offlineSyncId);
        if (claim == null) {
            return 0;
        }
        int cleared = 0;
        synchronized (claim.monitor) {
            claim.closed = true;
            if (releaseLease && !claim.lost) {
                cleared = transactions.execute(status -> clearInTransaction(offlineSyncId, claim.ownedAt));
            }
        }
        claims.stopNested(offlineSyncId);
        return cleared;
    }

    private Outcome claimInTransaction(long offlineSyncId) {
        Session session = entityManager.unwrap(Session.class);
        return session.doReturningWork(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(CLAIM_SQL)) {
                statement.setLong(1, offlineSyncId);
                statement.setString(2, Constants.IN_PROGRESS);
                statement.setInt(3, leaseMinutes);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        return Outcome.rejected();
                    }
                    return new Outcome(offlineSyncId, rows.getTimestamp(1), rows.getTimestamp(2));
                }
            } catch (SQLException exception) {
                throw new IllegalStateException("Could not claim offline sync " + offlineSyncId, exception);
            }
        });
    }

    private Outcome claimNestedInTransaction(long offlineSyncId) {
        Session session = entityManager.unwrap(Session.class);
        return session.doReturningWork(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(CLAIM_NESTED_SQL)) {
                statement.setLong(1, offlineSyncId);
                statement.setString(2, Constants.FAILED);
                statement.setString(3, Constants.IN_PROGRESS);
                statement.setInt(4, leaseMinutes);
                statement.setString(5, Constants.IN_PROGRESS);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        return Outcome.rejected();
                    }
                    return new Outcome(offlineSyncId, rows.getTimestamp(1), rows.getTimestamp(2));
                }
            } catch (SQLException exception) {
                throw new IllegalStateException("Could not claim nested offline sync " + offlineSyncId, exception);
            }
        });
    }

    private void renew(ActiveClaim claim) {
        synchronized (claim.monitor) {
            if (claim.closed || claim.lost) {
                return;
            }
            Optional<Date> renewed = Objects.requireNonNullElse(
                    transactions.execute(status -> renewInTransaction(claim)), Optional.empty());
            if (renewed.isEmpty()) {
                claim.lost = true;
                Logger.logWarn(StringUtil.concatString(Constants.LOG_OUTBOX_PREFIX,
                        "processing lease lost offlineSyncId=", String.valueOf(claim.offlineSyncId)));
                return;
            }
            claim.ownedAt = renewed.get();
        }
    }

    private Optional<Date> renewInTransaction(ActiveClaim claim) {
        Session session = entityManager.unwrap(Session.class);
        return session.doReturningWork(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(
                    claim.nested ? RENEW_NESTED_SQL : RENEW_SQL)) {
                statement.setLong(1, claim.offlineSyncId);
                if (claim.nested) {
                    statement.setTimestamp(2, asTimestamp(claim.ownedAt));
                } else {
                    statement.setString(2, Constants.IN_PROGRESS);
                    statement.setTimestamp(3, asTimestamp(claim.ownedAt));
                }
                try (ResultSet rows = statement.executeQuery()) {
                    return rows.next() ? Optional.ofNullable(rows.getTimestamp(1)) : Optional.empty();
                }
            } catch (SQLException exception) {
                throw new IllegalStateException("Could not renew offline sync " + claim.offlineSyncId, exception);
            }
        });
    }

    private int clearInTransaction(long offlineSyncId, Date ownedAt) {
        Session session = entityManager.unwrap(Session.class);
        return session.doReturningWork(connection -> {
            try (PreparedStatement statement = connection.prepareStatement(CLEAR_SQL)) {
                statement.setLong(1, offlineSyncId);
                statement.setString(2, Constants.IN_PROGRESS);
                statement.setTimestamp(3, asTimestamp(ownedAt));
                return statement.executeUpdate();
            } catch (SQLException exception) {
                throw new IllegalStateException("Could not clear offline sync " + offlineSyncId, exception);
            }
        });
    }

    private ScheduledExecutorService scheduler() {
        synchronized (this) {
            if (renewals == null) {
                renewals = Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "offline-sync-processing-lease");
                    thread.setDaemon(true);
                    return thread;
                });
            }
            return renewals;
        }
    }

    private static Timestamp asTimestamp(Date ownedAt) {
        return ownedAt instanceof Timestamp timestamp ? timestamp : new Timestamp(ownedAt.getTime());
    }

    /**
     * Result of one claim attempt. {@code previousStartedAt} is null when the row was idle.
     */
    public record Outcome(long offlineSyncId, Date ownedAt, Date previousStartedAt) {

        public boolean acquired() {
            return ownedAt != null;
        }

        public static Outcome rejected() {
            return new Outcome(0L, null, null);
        }
    }

    /**
     * The consumer that loaded the row no longer owns its lease.
     */
    public static final class StaleProcessingClaimException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        public StaleProcessingClaimException(long offlineSyncId) {
            super("Processing lease lost for offline sync " + offlineSyncId);
        }

        public static boolean causedBy(Throwable throwable) {
            for (Throwable current = throwable; current != null; current = current.getCause()) {
                if (current instanceof StaleProcessingClaimException) {
                    return true;
                }
            }
            return false;
        }
    }
}
