package com.mdtlabs.coreplatform.offlineservice.common;

/**
 * <p>
 * To define the common static parameter used all over the application.
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
public class Constants {

    // Offline service
    public static final int TEN = 10;
    public static final String TYPE = "type";
    public static final String IN_PROGRESS = "InProgress";
    public static final int ONE = 1;
    public static final String FIELD_TRACE_ID = "traceID";
    public static final int ZERO = 0;
    public static final String DOT = ".";
    public static final int BUFFER_SIZE = 1024;
    public static final String HASH_ALGORITHM_SHA_256 = "SHA-256";
    public static final int SIXTEENTH = 16;
    public static final int TWELVE = 12;
    public static final String FIELD_MESSAGE_GROUP_ID = "MessageGroupId";
    /**
     * Header set by a Failed Sync retry that replays one Assessment / HouseholdMember row through an envelope
     * addressed to its parent map row. The consumer processes the envelope's children without touching the
     * parent row, whatever the parent's status.
     */
    public static final String FIELD_CHILD_REPLAY = "childReplay";
    public static final String LOG_CHILD_REPLAY = "child replay through parent traceId=";
    public static final String LOG_CHILD_REPLAY_FAILED = "child replay failed traceId=";
    /** Lane labels, for trace logs only. */
    public static final String LANE_FIELD = "field";
    public static final String LANE_MIGRATION = "migration";
    /** Bind value for the sweeper's lane IN-list when no migration device is configured; the query ignores it. */
    public static final String NO_MIGRATION_DEVICE_PLACEHOLDER = "-";
    /** Field-priority gate mode that stops the migration container outright (UHIS-3239). */
    public static final String FIELD_PRIORITY_STRICT = "STRICT";
    public static final String COMMA = ",";
    public static final String SUCCESS = "Success";
    public static final long THREE = 3;
    /** Automatic consumer re-queues allowed per sync row before it is marked Failed (UHIS-3190). */
    public static final int DEFAULT_CONSUMER_MAX_RETRIES = 3;
    public static final String FAILED = "Failed";
    public static final String FILE_EXTENSION_JSON = ".json";
    public static final String FILE_EXTENSION_JSON_GZ = ".json.gz";
    public static final String CLIENT = "job";
    /** Marks a sync served from a pre-generated file rather than assembled on the request. */
    public static final String SYNC_MODE_PRE_GENERATED = "PreGenerated";
    public static final String PRE_SYNC_TEMP_FILE_PREFIX = "pre-sync-";
    /** Owner-only POSIX mode for private pre-sync temp directories (S5443). */
    public static final String POSIX_OWNER_RWX = "rwx------";
    /** Owner-only POSIX mode for private pre-sync temp files (S5443). */
    public static final String POSIX_OWNER_RW = "rw-------";
    /** Opt-in refresh strategy that merges deltas into every file each run; default is lazy. */
    public static final String PRE_SYNC_REFRESH_STRATEGY_PROACTIVE = "PROACTIVE";
    public static final String FORWARD_SLASH = "/";
    /** Usernames matching this can be used verbatim in an S3 key; anything else is hashed instead. */
    public static final java.util.regex.Pattern PRE_SYNC_SAFE_KEY_PATTERN =
            java.util.regex.Pattern.compile("[A-Za-z0-9._@+-]{1,200}");
    public static final String CONTENT_DISPOSITION_HEADER = "Content-Disposition";
    public static final String CONTENT_LENGTH_HEADER = "Content-Length";
    public static final String CONTENT_ENCODING_HEADER = "Content-Encoding";
    public static final String GZIP = "gzip";
    public static final String HOUSEHOLD = "Household";
    public static final String HOUSEHOLD_MEMBER = "HouseholdMember";
    public static final String ASSESSMENT = "Assessment";
    public static final String MEMBER_ASSESSMENT_FOLLOW_UP_MAP = "MemberAssessmentFollowUpMap";
    public static final String HOUSEHOLD_MEMBER_MAP = "HouseholdMemberMap";

    /** Legacy offline_sync.type value; no longer processed, kept only to fail out any pre-UHIS-2079
     * queued rows cleanly instead of leaving them stuck InProgress (see UHIS-2079). */
    public static final String HOUSEHOLD_MEMBER_LINK = "householdMemberLink";
    public static final String FOLLOW_UP = "FollowUp";
    public static final String IDS = "ids";
    public static final String REQUEST_ID = "requestId";
    public static final String APP_VERSION_NAME = "appVersionName";
    public static final String DEVICE_ID = "deviceId";
    public static final String HOUSEHOLD_ID = "householdId";
    public static final String HOUSEHOLDS = "households";
    public static final String HOUSEHOLD_MEMBERS = "householdMembers";
    public static final String HOUSEHOLD_MEMBER_ID = "householdMemberId";
    public static final String ASSESSMENTS = "assessments";
    public static final String FOLLOW_UPS = "followUps";
    public static final String REFERENCE_ID = "referenceId";
    public static final String TXN_ID = "txnId";
    public static final String DEDUP_SKIPPING_DUPLICATE_TXN_ID = "[DEDUP] Skipping duplicate txnId=";
    /** Starts the error of a row rejected as an in-request txnId repeat; FailedSyncClassifier matches on it. */
    public static final String DUPLICATE_TXN_ID_ERROR = "Duplicate txnId ";
    /**
     * Times one create request's ingest transaction (queued rows + outbox + txnId ledgers) is attempted when it
     * collides with a concurrent request on the txn_id unique index; the last collision is rethrown.
     */
    public static final int INGEST_TRANSACTION_MAX_ATTEMPTS = 3;
    public static final String LOG_NESTED_CLAIM_ACQUIRED = "nested processing claim acquired offlineSyncId=";
    public static final String LOG_NESTED_CLAIM_SKIPPED =
            "nested row is held by another consumer or no longer processable, skipped offlineSyncId=";
    public static final String LOG_NESTED_CLAIM_PREVIOUS = " previousStartedAt=";
    public static final String LOG_INGEST_TXN_ID_COLLISION =
            "[DEDUP] Ingest transaction hit unique txn_id constraint; rolled back and retrying requestId=";
    public static final String UPDATED_AT = "updatedAt";
    public static final String VILLAGE_ID = "villageId";
    public static final String ORGANIZATION_ID = "organizationId";
    public static final String ENCOUNTER = "encounter";
    public static final String MEMBER_ID = "memberId";
    public static final String PROVENANCE = "provenance";
    public static final String MODIFIED_DATE = "modifiedDate";
    public static final String USER_ID = "userId";
    public static final String TYPES = "types";
    public static final String STATUSES = "statuses";
    public static final String AWS_ENVIRONMENT_EKS = "eks";
    /** Object storage backend: real AWS S3 (default). */
    public static final String STORAGE_PROVIDER_S3 = "s3";
    /** Object storage backend: Google Cloud Storage (GCP / GKE). */
    public static final String STORAGE_PROVIDER_GCS = "gcs";
    /** Object storage backend: local filesystem under {@code app.storage.local-base-path} (local testing). */
    public static final String STORAGE_PROVIDER_LOCAL = "local";
    public static final String SIGNATURE_FILE = "signatureFile";
    public static final String CREATE_METHOD = "Offline sync create";
    /** Error code for a fetch rejected because the user's remote resync is frozen (UHIS-3301). */
    public static final int RESYNC_FROZEN_ERROR_CODE = 1011;

    public static final String FETCH_METHOD = "Offline sync fetch";
    public static final String STATUS_METHOD = "Offline sync status";
    public static final String FETCH_HOUSEHOLDS_METHOD = "Offline sync fetch - households";
    public static final String FETCH_MEMBERS_METHOD = "Offline sync fetch - members";
    public static final String FETCH_PREGNANCY_INFO_METHOD = "Offline sync fetch - pregnancy-info";
    public static final String FETCH_FOLLOW_UPS_METHOD = "Offline sync fetch - follow-ups";
    public static final String FETCH_MEMBER_ASSESSMENT_HISTORY_METHOD = "Offline sync fetch - member-assessment-history";
    public static final String SYNC_MODE = "syncMode";
    public static final String MESSAGE = "message";
    public static final String OFFLINE_CREATE_MESSAGE = "Offline Sync Created Successfully";
    public static final String PNC_MOTHER = "PNC_MOTHER";
    public static final String PREGNANCYOUTCOME = "PREGNANCYOUTCOME";
    public static final String CHILDREN = "children";
    public static final String NON_COMMUNITY = "NON_COMMUNITY";
    public static final String COMMUNITY = "COMMUNITY";
    public static final String WRONG_NUMBER = "WRONG_NUMBER";
    public static final String SUCCESSFUL = "SUCCESSFUL";
    public static final String UN_SUCCESSFUL = "UNSUCCESSFUL";
    public static final String UN_ANSWERED = "UN_ANSWERED";

    public static final String AFRICA = "AFRICA";
    public static final String REQUEST_FROM = "requestFrom";
    public static final int INT_FIVE = 5;
    public static final String APP_TYPE = "appType";
    public static final String LAST_SYNC_DATE = "lastSyncDate";
    public static final String SPICE_USER_ID = "spiceUserId";

    /** JSON key for role snapshot on provenance when queuing offline household members. */
    public static final String SPICE_ROLE = "spiceRole";

    public static final String CREATED_BY_SPICE_USER_ID = "createdBySpiceUserId";
    public static final String CREATED_BY_ROLE_NAME = "createdByRoleName";

    /** Legacy offline_sync.type value; no longer processed, kept only to fail out any pre-UHIS-2079
     * queued rows cleanly instead of leaving them stuck InProgress (see UHIS-2079). */
    public static final String RX_BUDDY = "RxBuddy";

    public static final int NINE = 9;

    public static final String SUMMARY = "summary";
    public static final String REFERRAL_FACILITY_TYPE = "referralFacilityType";
    public static final String REFERRED_SITE_ID = "referredSiteId";

    /** Outbox row is waiting for a confirmed RabbitMQ publish. */
    public static final String OUTBOX_PENDING = "PENDING";
    /** Outbox row was accepted by RabbitMQ. */
    public static final String OUTBOX_PUBLISHED = "PUBLISHED";
    /** Outbox row will not be retried (poison or unroutable after the configured cap). */
    public static final String OUTBOX_FAILED = "FAILED";
    /**
     * Stored when the sweeper stops recovering a row and no earlier publish error was recorded.
     * A non-blank {@code offline_sync.error_message} is left as it is.
     */
    public static final String OFFLINE_SYNC_RECOVERY_EXHAUSTED = "Offline sync recovery attempts exhausted";
    public static final String TABLE_OFFLINE_SYNC_OUTBOX = "offline_sync_outbox";
    public static final String COLUMN_PROCESSING_STARTED_AT = "processing_started_at";
    public static final String LOG_OUTBOX_PREFIX = "[OUTBOX] ";
    /** Startup lines for the UHIS-3190 feature flag; operators grep for the prefix. */
    public static final String LOG_RELIABILITY_PREFIX = "[UHIS-3190] ";
    public static final String LOG_RELIABILITY_ENABLED = "RabbitMQ reliability feature ENABLED";
    public static final String LOG_RELIABILITY_DISABLED =
            "RabbitMQ reliability feature DISABLED - using legacy publishing";
    public static final String LOG_RELIABILITY_PENDING_WAITING =
            " outbox rows are PENDING and will not be published while the feature is disabled."
                    + " They are kept unchanged and resume when it is enabled again.";
    public static final String LOG_RELIABILITY_PENDING_NONE = "No PENDING outbox rows are waiting.";
    public static final String LOG_RELIABILITY_PENDING_UNKNOWN =
            "PENDING outbox rows could not be counted (outbox table unavailable?): ";
    /** Startup line naming the publish mode; followed by one of the three mode descriptions below. */
    public static final String LOG_PUBLISH_MODE = "Offline sync publish mode: ";
    public static final String PUBLISH_MODE_ORIGINAL = "ORIGINAL (direct fire-and-forget publish, no outbox)";
    public static final String PUBLISH_MODE_DIRECT_WITH_OUTBOX_FALLBACK =
            "DIRECT_WITH_OUTBOX_FALLBACK (confirmed direct publish after commit, outbox only on failure)";
    public static final String PUBLISH_MODE_OUTBOX_ONLY = "OUTBOX_ONLY (every row is published through the outbox)";
    /** Log prefix of the direct publisher. Operators grep for it next to {@link #LOG_OUTBOX_PREFIX}. */
    public static final String LOG_DIRECT_PUBLISH_PREFIX = "[DIRECT-PUBLISH] ";
    public static final String LOG_DIRECT_PUBLISH_FALLBACK = "publish failed, stored in outbox";
    public static final String LOG_DIRECT_PUBLISH_SKIPPED = "direct publish skipped, stored in outbox";
    public static final String LOG_DIRECT_PUBLISH_PERMANENT = "publish failed permanently, not retried";
    public static final String LOG_DIRECT_PUBLISH_OUTBOX_FAILED =
            "could not store the message in the outbox; the sweeper recovers the row";
    public static final String LOG_DIRECT_PUBLISH_CIRCUIT_OPENED = "circuit opened for ms=";
    public static final String LOG_DIRECT_PUBLISH_CIRCUIT_CLOSED = "circuit closed, broker is accepting messages";
    public static final String LOG_LANE = " lane=";
    public static final String LOG_KIND = " kind=";
    /** Stored as last_error on a row that was sent to the outbox without a broker attempt. */
    public static final String DIRECT_PUBLISH_CIRCUIT_OPEN = "Direct publish skipped: broker circuit is open";
    /** Stored on offline_sync when a non-retryable direct publish failure carried no message of its own. */
    public static final String DIRECT_PUBLISH_PERMANENT_FAILURE = "Direct publish failed with a non-retryable error";
    /** Metric reason tag for a row sent to the outbox without a broker attempt. */
    public static final String METRIC_REASON_SKIPPED = "skipped";
    public static final String METRIC_REASON_PUBLISHED = "published";
    /** Metric reason tag for a message that was sent but not confirmed in time, left to the sweeper. */
    public static final String METRIC_REASON_UNCONFIRMED = "unconfirmed";
    public static final String LOG_DIRECT_PUBLISH_UNCONFIRMED =
            "publish sent but not confirmed in time, not stored in outbox; the sweeper recovers the row if it was lost";
    public static final String LOG_DIRECT_PUBLISH_MARKER_FAILED =
            "could not record the confirmed publish; the sweeper may publish these rows again ids=";
    public static final String LOG_SWEEPER_CONFIRMATIONS_UNAVAILABLE =
            "could not read direct-publish confirmations, unclaimed rows without an outbox entry wait for the next run lane=";
    /**
     * Redis key prefix of the marker a confirmed direct publish leaves for the sweeper, followed by the
     * offline_sync id. Its presence means the message reached the broker, so a row that has no outbox entry
     * and was never claimed is still waiting in the queue, not lost.
     */
    public static final String DIRECT_PUBLISH_CONFIRMED_KEY_PREFIX = "offline:sync:direct:confirmed:";
    public static final String DIRECT_PUBLISH_CONFIRMED_VALUE = "1";
    /** Added to the marker's lifetime past the sweeper's no-outbox window, to absorb clock skew between pods. */
    public static final int DIRECT_PUBLISH_CONFIRMED_TTL_MARGIN_MINUTES = 5;
    public static final String EMPTY_RESPONSE_BODY = "Downstream service returned an empty response body";
    public static final String MISSING_TRACE_ID = "traceID header is missing";
    public static final String LOG_TRACE_ID = " traceId=";
    public static final String LOG_OUTBOX_ID = " outboxId=";
    public static final String LOG_SWEEPER_PREFIX = "[SWEEPER] ";
    /** streamBridge.send returned without handing the message to the binder. */
    public static final String PUBLISH_NOT_CONFIRMED = "RabbitMQ publish was not confirmed";
    /** Publisher confirm future completed with ack=false. */
    public static final String NEGATIVE_PUBLISHER_CONFIRM = "Negative publisher confirm";
    /** Mandatory publish was returned because the broker could not route it. */
    public static final String MESSAGE_RETURNED_BY_BROKER = "Message was returned by the broker";
    /** The confirm future failed. */
    public static final String FAILED_TO_GET_PUBLISHER_CONFIRM = "Failed to get publisher confirm";
    /** The confirm future did not complete within the configured wait. */
    public static final String TIMED_OUT_AWAITING_PUBLISHER_CONFIRM = "Timed out awaiting publisher confirm";
    public static final String NO_MESSAGE_BROKER = "No message broker is enabled";
    public static final String MALFORMED_OFFLINE_SYNC_MESSAGE = "malformed offline sync message";

    /** Log fragment used when appending a pre-sync collection name. */
    public static final String LOG_COLLECTION = " collection=";
    /** Log fragment used when appending a failure reason. */
    public static final String LOG_REASON = " reason=";
    public static final String LOG_OFFLINE_SYNC_ID = " offlineSyncId=";
    /** Log fragment used when appending an offline sync transaction id. */
    public static final String LOG_TXN_ID = " txnId=";
    /** Log fragment used when appending an offline sync status. */
    public static final String LOG_STATUS = " status=";
    /** Log prefix for a failed pre-sync slice generation. */
    public static final String PRE_SYNC_GENERATION_FAILED_USER = "Pre-sync generation failed user=";
    /** Log prefix when selecting the offline object-storage backend. */
    public static final String OFFLINE_OBJECT_STORAGE_PROVIDER = "Offline object storage provider=";

    private Constants() {

    }

}