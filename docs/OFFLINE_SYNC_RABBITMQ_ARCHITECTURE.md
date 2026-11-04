# Offline sync, RabbitMQ, and `offline_sync`: architecture

**Scope:** `uhis_dev` **offline-service** — how RabbitMQ is used, what happens when the broker is unavailable or busy, and the design changes that make work reliably processed after RabbitMQ recovers and keep migration traffic from delaying field sync.

**Primary code:** `offline-service` — `OfflineSyncServiceImpl`, `FailedSyncServiceImpl`, `ProducerService`, `RabbitMQConsumerService`, `AWSConsumerService`, `application.yml`.

**Tickets covered:** UHIS-3069 (migration lane), UHIS-3190 (transactional outbox, publisher confirms, sweeper — fixes the UHIS-3120 class of failure), UHIS-3239 (field-priority gate).

**How to read this document:** sections marked **Baseline** describe the system before these tickets (`uhis-dev`) and are the findings that motivated them. Sections marked **Planned** describe the target state. Each recommendation in §8 is mapped to the ticket that realises it, with the residual gaps in §9.

---

## 1. Executive summary

**Baseline.** **PostgreSQL (`offline_sync`)** is a **persistence and correlation store** and **RabbitMQ** is the **only asynchronous delivery path** for downstream processing. **No component scans `offline_sync` by status** (for example `InProgress`) and republishes messages when the broker returns. If publishing fails after rows are written — the natural failure mode when RabbitMQ is down — rows can remain **`InProgress` indefinitely** unless an operator republishes manually or the client resubmits. Separately, migration batches and field-device uploads share **one exchange, one group and one set of five consumers**, so a migration backlog delays field sync and the only dial (shared concurrency) slows field workers too.

**Planned.** Three changes address this, in layers:

| Layer | Ticket | Effect |
|---|---|---|
| Which queue | **UHIS-3069** | Migration traffic (identified by request `deviceId`) goes to its own exchange, group and consumer, with its own concurrency and an off switch |
| Gets there at all | **UHIS-3190** | Publish intent is written in the same transaction as the `offline_sync` row (outbox); a scheduler publishes with broker confirms and backoff; a sweeper re-drives rows that never started |
| How fast it drains | **UHIS-3239** | Migration concurrency is throttled while field work is waiting and restored when the field queue is quiet |

With these, “requests accepted while RabbitMQ is down are processed when it comes up” is satisfied by the outbox, and field sync no longer queues behind migrations. What remains open is listed in §9.

---

## 2. Status values in the database

Offline-service persists status strings in **`offline_sync.status`** (per queued work item) and **`offline_sync_log.status`** (per API “create offline sync” call). Values are defined in `offline-service` as `Constants.IN_PROGRESS`, `Constants.SUCCESS`, and `Constants.FAILED` (`com.mdtlabs.coreplatform.offlineservice.common.Constants`).

### 2.1 `offline_sync.status` (per entity row) — Baseline, unchanged by the tickets

| Status value | Application constant | When it is set |
|--------------|----------------------|----------------|
| **`InProgress`** | `IN_PROGRESS` | On insert when `constructOfflineSync` builds rows (household, member map, assessments, etc.). Indicates the row is intended for asynchronous processing via the queue. It is **not** a guarantee that a message was accepted by RabbitMQ. |
| **`Success`** | `SUCCESS` | After `processRequestQueue` completes the type-specific work (e.g. spice/Feign calls) successfully for that row. |
| **`Failed`** | `FAILED` | Terminal failure on the consumer path — for example after **`retry_attempts` ≥ 3** in `processRequestQueue`, or other code paths that explicitly mark the row failed. |

The column is **`VARCHAR(255)`** in schema migrations; there is **no database enum** enforcing these values. Rows inserted or updated **outside** offline-service (SQL, migrations, other tools) could contain other strings; the service code only writes the three values above.

With UHIS-3190, `InProgress` keeps its meaning (“accepted, work not finished”), but **“is it on the broker?” moves to the outbox row**, which has its own state (§2.3). `offline_sync.processing_started_at` is added as a consumer-side claim marker, and rows also carry `device_id` (already present), which the lane routing relies on (UHIS-3069).

### 2.2 `offline_sync_log.status` (request-level log) — Baseline

The same three string values are used for the **log row** associated with each `createOfflineSync` invocation:

| Status value | Typical meaning |
|--------------|-----------------|
| **`InProgress`** | Log row created at start of handling (before final outcome). |
| **`Success`** | The `createOfflineSync` path completed without throwing (including successful publish attempt as implemented today). |
| **`Failed`** | An exception was handled in `handleSyncException` (e.g. queue unreachable, validation error). |

**Operational note (baseline):** When RabbitMQ is down at publish time, **`offline_sync_log.status`** could end as **`Failed`** while related **`offline_sync`** rows remained **`InProgress`** — see §5.1. With the outbox the request no longer publishes, so a broker outage no longer fails the request: the log row succeeds and the outbox holds the pending publish.

### 2.3 `offline_sync_outbox` (new, UHIS-3190) — Planned

Created by a Flyway migration in **user-service** (which owns the schema); it must exist before the offline-service image that writes to it is deployed.

| State | Meaning |
|---|---|
| **`PENDING`** | Written in the same transaction as the `offline_sync` row; not yet confirmed by the broker. Claimed in batches under a lease; on failure rescheduled with capped exponential backoff (1 s, 2 s, 4 s … 60 s, max 8 attempts). |
| **`PUBLISHED`** | The broker confirmed the publish. |
| **`FAILED`** | Retries exhausted. Needs an operator or the sweeper. |

Each row stores its **destination binding** (field or migration channel, §3.2) so a re-publish goes back to the lane the row was admitted on.

---

## 3. Architecture

### 3.1 Baseline (conceptual)

```mermaid
sequenceDiagram
    participant Client
    participant API as Offline API
    participant DB as PostgreSQL offline_sync
    participant Pub as ProducerService StreamBridge
    participant RMQ as RabbitMQ
    participant Cons as RabbitMQConsumerService
    participant Proc as processRequestQueue

    Client->>API: POST create offline sync
    API->>DB: saveAll rows (status InProgress)
    API->>Pub: sendBulkMessage / per-message send
    Pub->>RMQ: publish (Spring Cloud Stream)
    RMQ->>Cons: deliver message
    Cons->>Proc: processRequestQueue(payload, headers)
    Proc->>DB: findById(traceID), update SUCCESS/FAILED
```

**Important:** The arrow **DB → RMQ** is **not** “database triggers a poll”; it is **only** “API already saved rows, then API tries to publish.” There is **no reverse** flow from DB to queue on broker recovery.

### 3.2 Planned (UHIS-3069 + UHIS-3190 + UHIS-3239)

```mermaid
sequenceDiagram
    participant Client
    participant API as Offline API
    participant DB as PostgreSQL
    participant Pub as OutboxPublisher (1s, ShedLock)
    participant RMQ as RabbitMQ
    participant FC as Field consumer (5)
    participant MC as Migration consumer (2, opt-in)
    participant Gate as FieldPriorityGate (per pod)

    Client->>API: POST create offline sync (deviceId)
    API->>DB: TX: offline_sync (InProgress) + outbox (PENDING, destination = lane)
    Pub->>DB: claim PENDING batch (lease)
    Pub->>RMQ: sendConfirmed(destination) - field or migration exchange
    RMQ-->>Pub: confirm -> outbox PUBLISHED (else retry/backoff)
    RMQ->>FC: field queue
    RMQ->>MC: migration queue
    Gate->>RMQ: field queue depth
    Gate->>MC: throttle / restore concurrency
    FC->>DB: processRequestQueue -> Success/Failed
    MC->>DB: processRequestQueue -> Success/Failed
```

Lane selection (UHIS-3069): `ProducerService.isMigrationDevice(deviceId)` against `app.migration-device-ids`. `deviceId` is used rather than the authenticated user because the migration runner logs in as each individual Shasthya Kormi. Retries and failed-sync replays decide the lane from the row’s own `device_id`, so they return to the queue they came from. The response envelope (`generateResponse`) is always field. The lane is opt-in: it needs its own exchange and group **and** `MIGRATION_CONSUMER_ENABLED=true`; `MigrationLaneGuard` stops the migration consumer if its exchange equals the field exchange (which would otherwise add threads to the field queue, or deliver every message twice).

Recovery loop (UHIS-3190): `StuckOfflineSyncSweeper` (60 s) re-enqueues rows that have been `InProgress` for over 10 minutes with no pending outbox row, up to 5 recoveries per row. A consumer processing claim makes a duplicate delivery of a running row a no-op.

Throttling (UHIS-3239): every pod polls the field queue depth and its own in-flight field count; above the high watermark the migration container drops to a floor (or stops, in `STRICT` mode) and returns to full concurrency below the low watermark, with hysteresis and a starvation guard.

---

## 4. How RabbitMQ is used

### 4.1 Stack and configuration

- **Spring Cloud Stream** with **RabbitMQ binder**.
- **Producer:** `ProducerService` uses `StreamBridge.send(channel, message)` when `app.is-rabbitmq-sqs-enabled` is true (`IS_RABBITMQ_SQS_ENABLED`). Baseline: one channel. Planned: `RabbitMQProducerService-out-0` (field) and `RabbitMQMigrationProducerService-out-0` (migration); the outbox publisher uses `sendConfirmed(binding, …)`, which throws unless the broker confirms.
- **Bindings** (from `application.yml`): baseline — producer `RabbitMQProducerService-out-0` and consumer `rabbitMQConsumerService-in-0` share destination `${RABBIT_MQ_EXCHANGE_NAME}` and group `${RABBIT_MQ_GROUP}`. Planned — a second pair, `RabbitMQMigrationProducerService-out-0` and `rabbitMQMigrationConsumerService-in-0`, on `${RABBIT_MQ_MIGRATION_EXCHANGE_NAME}` / `${RABBIT_MQ_MIGRATION_GROUP}`, with `auto-startup: ${MIGRATION_CONSUMER_ENABLED:false}` and concurrency `${RABBIT_MQ_MIGRATION_CONCURRENCY:2}`. Consumer binding names derive from the bean name; a mismatch is silently ignored and the consumer binds to an anonymous queue (UHIS-2569).
- **Binder property path:** the Rabbit binder reads `spring.cloud.stream.rabbit.bindings.*`. The existing `max-concurrency` entry sits at `spring.cloud.rabbit.bindings.*`, so `RABBIT_MQ_MAX_CONCURRENCY` has never applied and the field consumer runs at its fixed `concurrency` with no dynamic scaling. Correcting it would enable scale-up to 10 in production, so it is a separate decision (§9). Binder-level settings the outbox depends on (`use-confirm-header`) must not be placed at the wrong path.
- **Dual messaging:** The same service can also use **AWS SQS** when `app.is-aws-sqs-enabled` is true; both paths may be active depending on environment flags. The lane split affects RabbitMQ only; the SQS path uses the queue URL as given.

### 4.2 Message shape and correlation

- Each `offline_sync` row is created with **`request_data`** (JSON payload for workers) and status **`InProgress`**.
- Messages embed a **`traceID` header** set to the row’s **`id`**. The consumer calls `processRequestQueue`, which loads `OfflineSync` via `findByIdAndIsDeletedFalse(traceId)` and runs type-specific Feign calls to **spice-service** (and related services).

This is **effective for correlating** queue messages to DB rows and for **observability** (log lines include trace id). The lane is **not** carried on the message: callers decide it from `deviceId` and pass it to the producer, so there is no message-format change.

### 4.3 Consumer behavior

- Baseline: `RabbitMQConsumerService` implements `Consumer<Message<String>>`, parses a JSON array of `ConsumerData`, and delegates to `processRequestQueue` per item.
- Planned: the shared work moves into `OfflineSyncMessageHandler`; `RabbitMQConsumerService` (field) and `RabbitMQMigrationConsumerService` (migration) are thin delegates. They compose rather than inherit so per-lane behaviour — the in-flight counter the gate needs — attaches to the field bean only.
- **Consumer-side failures:** `processRequestQueue` increments `retry_attempts`, may **republish** via `constructAndSendRetryQueue` (to the same lane), or marks **`FAILED`** after enough retries.

That retry path **assumes a message already reached the consumer**. It does **not** address **publish-time** or **never-enqueued** scenarios — which is what the outbox and sweeper cover (§8.1, §8.2).

---

## 5. End-to-end flow: `createOfflineSync`

### 5.1 Baseline

Relevant order of operations in `OfflineSyncServiceImpl#createOfflineSync`:

1. Log start in `offline_sync_log`.
2. Validate and enrich request.
3. **`constructOfflineSync`** → **`offlineSyncRepository.saveAll(...)`** — persists one or more `offline_sync` rows with **`InProgress`**.
4. **`processMessageEntries(constructMessageEntries(offlineSyncs))`** — builds Spring `Message<String>` payloads and calls **`ProducerService.sendBulkMessage`** (or batched sublists).
5. On success, **`offline_sync_log`** is updated to success in the `finally` block.

**There is no `@Transactional` on this service method** (verified in `OfflineSyncServiceImpl`): JPA will **commit** `saveAll` according to default transaction boundaries, which means **database state can be durable before publish completes**.

**When RabbitMQ is down at publish time:**

- `streamBridge.send` (or underlying Rabbit client) can throw (e.g. connection errors). `handleSyncException` maps connection-style failures to **`ServicesException` code 1009** and marks **`offline_sync_log` as `FAILED`**.
- **Critical gap:** The **`offline_sync` rows are not rolled back** and are **not** updated to `FAILED`. They typically remain **`InProgress`** even though **no message was accepted by the broker** (or a **partial** batch may have been sent if failure occurs mid-loop).

This is the scenario “DB shows `InProgress`, but the queue has no (or incomplete) work”, and **when RabbitMQ returns, nothing automatically republishes** those rows.

### 5.2 Planned

1. Log start; validate and enrich (unchanged).
2. Resolve the lane from the request `deviceId` (UHIS-3069).
3. In **one transaction**, save the `offline_sync` rows and write an outbox row per message with the resolved destination (UHIS-3190).
4. Return. Publishing happens afterwards — immediately via an after-commit event, with the 1 s scheduler as the safety net — so a broker outage no longer fails the request.
5. The publisher sends with confirms; on failure it backs off and retries; the sweeper recovers rows that were accepted but never started.

The old direct-publish paths in `createOfflineSync`, retry and replay are **bypassed, not wrapped**, when the outbox is present, so the lane has to be resolved at enqueue time and stored on the outbox row. Otherwise every outbox row would address the field queue and the migration lane would be declared but never published to.

---

## 6. Effectiveness assessment

| Area | Baseline behavior | Assessment | Planned |
|------|-------------------|------------|---------|
| **Decoupling** | API returns after DB + publish attempt; work is async via queue | Good for throughput and resilience of **downstream** systems once messages exist | API returns after DB commit only; publish is fully async (3190) |
| **Correlation** | `traceID` ↔ `offline_sync.id` | Clear and simple | Unchanged |
| **Field vs migration isolation** | One queue, one pool | **Poor** — migration backlog delays field uploads | Separate queue and consumer (3069) |
| **Priority under DB contention** | None | Two queues would still compete for the DB | Gate throttles migration while field waits (3239) |
| **Rabbit down at publish** | Rows can stay `InProgress`; log may show `FAILED` | **Poor** — split-brain between log and detail rows; **no automatic retry** | Outbox accumulates and drains; retry with backoff (3190) |
| **Partial publish** | Batch sends in chunks of 10; failure mid-batch | **Risky** — some rows processed, others stuck without reconciliation | Per-row outbox state; sweeper catches the rest (3190) |
| **Broker recovery** | No sweeper / outbox | **Does not** satisfy “process when RabbitMQ comes up” | Satisfied by outbox + sweeper (3190) |
| **Broker accepted vs connected** | Not distinguished | Silent loss possible | Publisher confirms (3190), once verified on a real broker (§9) |
| **Consumer idempotency** | Depends on spice APIs and row state | Must be validated per operation type | Consumer processing claim skips duplicate delivery of a running row (3190); `txnId` dedup unchanged |
| **Observability** | Logs + DB status | Moderate; no “publish pending” state | Outbox state, Micrometer counters (failures, nacks, swept rows), `[FIELD-PRIORITY]` and `[UHIS-3069]` log lines |

---

## 7. Gap vs required scenario

**Required:** If offline requests are accepted and stored while RabbitMQ is unavailable, **they must eventually be processed** after RabbitMQ is healthy.

**Baseline guarantees:**

- **At-most-once publish** from the API’s perspective unless something else republishes (no durable outbox table).
- **No automatic reconciliation** between `offline_sync` and the broker.
- **Status `InProgress`** is overloaded: it means “created, intended for async processing,” not “message successfully queued.”

**Planned guarantees:** durable publish intent in the same transaction as the row, at-least-once publish with confirms and bounded retries, a sweeper for rows that are accepted but never started, and idempotent consumption through the claim and `txnId` rules. End-to-end remains **at-least-once**; see §9 for what is not yet covered.

---

## 8. Recommendations and how the tickets realise them

### 8.1 Transactional outbox (strongest pattern) — **UHIS-3190**

**Idea:** In the **same database transaction** as `offline_sync` insert, insert rows into an **`offline_sync_outbox`** table with payload and headers. A separate **OutboxPublisher** reads unpublished rows, publishes to RabbitMQ, and marks them **published** only after successful publish (with **publisher confirms**).

**When RabbitMQ is down:** transactions still commit; outbox rows accumulate; when the broker is up, the publisher drains the outbox.

**Realised as:** `OfflineSyncOutboxService.saveAllAndEnqueue`, `OfflineSyncOutboxPublisher` (batch of 20, 30 s lease, ShedLock, backoff, max 8 attempts), after-commit trigger plus 1 s schedule.

### 8.2 Scheduled reconciler / sweeper — **UHIS-3190**

**Idea:** A job selects `offline_sync` rows that were accepted but never progressed and republishes them.

**Realised as:** `StuckOfflineSyncSweeper` (60 s): rows `InProgress` longer than 10 minutes, with no pending outbox row, re-enqueued up to 5 times. Double processing is avoided by the claim (`claimForProcessing` / `processing_started_at`) and consumer idempotency.

**Interaction with UHIS-3239:** while the gate has throttled migration, migration messages sit unprocessed with rows `InProgress`, outbox `PUBLISHED` and `processing_started_at` null — the sweeper’s definition of stuck. To avoid churn, `OFFLINE_SWEEPER_STUCK_MINUTES` must be greater than `FIELD_PRIORITY_MAX_PAUSE_MINUTES` (defaults 10 and 15 violate this; for example 20 and 15), or the sweeper must become lane-aware.

### 8.3 Fix the failure path for consistency — **UHIS-3190** (partly)

On publish failure after `saveAll`, either roll back or move the rows to a retryable state. The outbox removes the failure path from the request: a publish failure no longer fails the API call or leaves the log row `Failed` with `InProgress` detail rows. **To verify:** what happens to the `offline_sync` row when an outbox row reaches `FAILED` after its retries (§9).

### 8.4 Publisher confirms and mandatory Rabbit for critical path — **UHIS-3190**

`sendConfirmed` throws unless the broker accepts the message. This depends on the binder waiting for the confirm, configured per producer binding with `use-confirm-header: true`, **including the migration producer binding**, and on the property being at the path the binder reads (§4.1). **Verify against a real broker** (kill the broker mid-batch; the outbox row must go to retry, not `PUBLISHED`).

### 8.5 Partial batch sends — **UHIS-3190**

Per-row outbox state replaces the in-loop `sendBulkMessage` batch, so a failure mid-batch leaves the remaining rows `PENDING` rather than lost.

### 8.6 Consumer hardening — **partly addressed**

- Duplicate delivery of a running row is skipped by the processing claim (3190).
- **Not addressed:** null-safe load in `processRequestQueue` for missing rows, a **DLQ and poison-message policy** on the Rabbit queues (now two), and idempotency of **spice-service** operations beyond the `txnId` rules.

### 8.7 Operational runbook — **partly superseded**

For stuck rows the sweeper replaces the SQL/manual republish. The failed-sync admin replay stays and now returns a row to its own lane. New runbook items: alert on migration-queue depth; before rolling the image back after migration rows were published to the migration queue, drain it or set `MIGRATION_CONSUMER_ENABLED=false`, otherwise the messages sit queued with rows `InProgress` (the UHIS-3120 / UHIS-2895 pattern).

### 8.8 Separate migration traffic and prioritise field work — **UHIS-3069, UHIS-3239** (new)

Added since the original baseline (§1): separate queue and consumer for migration, an off switch that doubles as the pause lever, a guard against mis-configuration, and a gate that throttles migration while field work waits. Migration load is still `RABBIT_MQ_MIGRATION_CONCURRENCY` × offline replicas, so per-pod concurrency and HPA limits still bound database load; priority is not protection.

---

## 9. Status model, residual gaps and open decisions

### 9.1 Status model

The illustrative `PendingPublish` / `Queued` states from the original baseline are realised on the **outbox row** (`PENDING` → `PUBLISHED` / `FAILED`) rather than as new `offline_sync.status` values, so client-facing statuses are unchanged:

| Status | Where | Meaning |
|---|---|---|
| `InProgress` | `offline_sync` | Accepted; work not finished |
| `PENDING` / `PUBLISHED` / `FAILED` | `offline_sync_outbox` | Publish intent / broker-confirmed / retries exhausted |
| `Success` / `Failed` | `offline_sync` | Terminal |

### 9.2 Residual gaps and decisions

1. **Outbox `FAILED` → row state.** Confirm what the `offline_sync` row and monitoring show once retries are exhausted and the sweeper’s 5 recoveries are spent.
2. **Confirms must be proven** on a real broker, for both producer bindings, before the outbox is relied on (§8.4).
3. **Binder property path** (`spring.cloud.rabbit.*` vs `spring.cloud.stream.rabbit.*`): fix as its own change (enables dynamic scale-up on the field consumer) or inside the outbox work.
4. **Sweeper window vs gate pause:** configuration pair or a lane-aware sweeper (§8.2).
5. **Migration concurrency sizing:** 2 per pod versus the previous shared 5 is roughly 60% less migration throughput per pod; agree a number against the 17-district plan.
6. **Lane resolution in the outbox:** must be stored on the row at enqueue time; ownership depends on which of 3069/3190 lands first.
7. **Not covered by any of the three:** DLQ/poison-message policy, null-safe consumer load, spice-service idempotency beyond `txnId`, and the SQS path (the lane split is RabbitMQ-only).

---

## 10. Phased implementation

| Phase | Original suggestion | Mapped to |
|---|---|---|
| A | Observability and consistency on publish failure | Outbox state + metrics (3190) |
| B | Sweeper | `StuckOfflineSyncSweeper` (3190) |
| C | Transactional outbox | `OfflineSyncOutbox*` (3190) |
| — | Isolate migration from field | Migration lane (3069) |
| — | Priority for field work | Field-priority gate (3239) |

Suggested order: **3069 → 3190 (with lane resolution at enqueue, migration confirm binding, binder-path decision) → 3239 (with the sweeper/gate window decided first).** 3069 is a no-op until configured, so it is safe to ship first.

**Deploy order:** user-service Flyway (outbox table) → offline-service image → ConfigMap with the lane variables on **all pods together** (`RABBIT_MQ_MIGRATION_EXCHANGE_NAME`, `RABBIT_MQ_MIGRATION_GROUP`, `MIGRATION_CONSUMER_ENABLED`, `RABBIT_MQ_MIGRATION_CONCURRENCY`, `MIGRATION_DEVICE_IDS`) → restart. The lane variables are all-or-none; the exchange must differ from the field exchange.

---

## 11. Job user (`jobuser@test.com`) and offline-service authentication

Offline-service obtains a bearer token for server-side calls (e.g. to spice-service) via **`getAccessToken()`** → **`getJobUserHeaders(username, password)`**, using **`app.jobUserName`** and **`app.jobUserPassword`** from configuration (`JOB_USER_NAME`, **`JOB_USER_PASSWORD`** in `application.yml`). That account must exist in **`user-service`** and match what auth expects on login.

### 11.1 When `jobuser@test.com` is created

The user row is **not** created at application startup. It is inserted by **Flyway** when migration **`V2026_03_05_003__CREATE_REGION_ADMIN_AND_ADMIN_MENUS.sql`** runs (`user-service`), after prerequisites exist (**`superuser@test.com`**, **`JOB_USER`** role from **`V1__create_tables.sql`**, Bangladesh country data, etc.).

That script:

- **Inserts** `jobuser@test.com` only if no row with that username exists yet.
- **Updates** an existing `jobuser@test.com` row to align fields (including password) with the current superuser.

The **`JOB_USER`** **role** is seeded in **`V1__create_tables.sql`**; the **user** `jobuser@test.com` appears on **first successful application** of **`V2026_03_05_003`**.

### 11.2 Password stored in the database at creation

The migration does **not** assign an independent random password. On insert, **`user.password`** for `jobuser@test.com` is set to **`su.password`** — the same **`password` column value as `superuser@test.com`** at migration time. A follow-up **`UPDATE`** keeps `jobuser@test.com`’s **`password`** in sync with **`superuser@test.com`** when that migration runs.

On a **fresh** database, **`V1__create_tables.sql`** sets the superuser password using PostgreSQL **`PGP_SYM_ENCRYPT(...)`** with a platform key; the **plaintext** argument to that encrypt call is the long **hexadecimal** credential the stack uses for login (see **`V1`** migration in `user-service`). If **`superuser@test.com`**’s password is changed **later** in the DB, **`jobuser@test.com` is not automatically updated** unless you run equivalent SQL or a new migration — sync happens when **`V2026_03_05_003`** executes, not continuously.

### 11.3 Password used at login (offline-service / env)

**offline-service** reads **`JOB_USER_NAME`** (typically `jobuser@test.com`) and **`JOB_USER_PASSWORD`** and submits them as form fields to the auth login API. The Java field is named **`encryptedPassword`** in `OfflineSyncServiceImpl`, but it is wired to **`${JOB_USER_PASSWORD}`** — in local setups this is usually the **same hex string** as the plaintext operand in **`V1`’s `PGP_SYM_ENCRYPT`** for the seeded superuser, **not** the PostgreSQL PGP passphrase used as the second argument to `PGP_SYM_ENCRYPT` in the migration.

**Operational checklist:** `JOB_USER_PASSWORD` in **offline-service** (and any other job client) must match whatever **user-service/auth** validates for `jobuser@test.com` after decryption/comparison. Kubernetes samples often leave **`JOB_USER_PASSWORD`** empty and expect a **secret** to supply it.

---

## 12. Conclusion

RabbitMQ is used **appropriately as an async transport** between offline-service and background processing, with a **clean trace id** linking messages to `offline_sync`. In the baseline it was **not** a durable backlog keyed off the database, so **broker outages at publish time** produced **orphaned `InProgress` rows** with **no automatic recovery**, and migrations and field uploads shared one queue.

The three tickets close those gaps in layers: **UHIS-3069** gives migration its own lane, **UHIS-3190** makes publishing durable (outbox, confirms, sweeper) and **UHIS-3239** lets field work take priority. The design holds together only if the lane is resolved when the outbox row is written, every producer binding has publisher confirms, and the sweeper window exceeds the gate’s maximum pause. The remaining work is consumer hardening (DLQ, null-safe load, idempotency) and proving confirms on a real broker.

---

*Originally generated from a review of `uhis_dev/offline-service` (Spring Cloud Stream + RabbitMQ + JPA) and related `user-service` migrations; updated for UHIS-3069, UHIS-3190 and UHIS-3239. Review binding names and env flags (`IS_RABBITMQ_SQS_ENABLED`, `IS_AWS_SQS_ENABLED`, **`JOB_USER_NAME`**, **`JOB_USER_PASSWORD`**) per deployment.*
