# Jira ticket draft — Pre-generated first-time-sync payloads

> Handoff note: content below is intended to be pasted into a Jira ticket.
> Suggested project **UHIS**, issue type **Task** (or **Story**), parent epic/story **UHIS-2360**.
> A ready-to-paste **Sub-task** for operational safety (kill switch / GCS / soft-delete upsert) is at the end of the Configuration section.

---

## Summary

Pre-generate offline-sync payload files nightly so a mobile first-time sync is served from a stored file instead of being assembled per request

---

## Description

### Problem

A first-time sync on the mobile app (`Spice-SL`) currently takes **~2 minutes**. Every first sync assembles its full payload live: `offline-service` fans out to `spice-service`, which in turn reads the FHIR store (households, members, pregnancy info) and Postgres (follow-ups). Nothing is reused between users or between syncs, so the cost is paid in full every time a device does an initial download.

First sync is not a one-off event per user. It is triggered by **client-local state** — the app treats a null last-synced preference as "first sync" — so it re-occurs on reinstall, device replacement, or a local DB wipe, at any point in the future.

### Goal

Move payload assembly off the request path. A nightly job pre-builds each user's first-sync payload into object storage; the sync endpoint then streams the stored file. Live assembly remains as the fallback, so a missing or stale file degrades to today's behaviour rather than failing.

Target: first sync drops from ~2 minutes to the time needed to stream a file (plus the app's own local persist).

### Scope note — the app already changed, backend must follow

The app migrated away from the single monolithic sync endpoint in **UHIS-2172** (merged to `uhis-dev` on 2026-09-07, commit `074a2839d`). It no longer calls `POST /offline-service/offline-sync/fetch-synced-data` at all. It now calls, **concurrently**:

- `POST /offline-service/offline-sync/households`
- `POST /offline-service/offline-sync/members`
- `POST /offline-service/offline-sync/follow-ups`

and then, **sequentially after those complete**, `POST /offline-service/offline-sync/member-assessment-history` (which now carries pregnancy episode fields via UHIS-2292 — mobile no longer calls `pregnancy-info`).

Consequences:

- First-sync wall time ≈ `max(the four concurrent calls)` + `member-assessment-history` + local persist. Caching only one of the four buys nothing unless it is the slowest.
- Caching must live on those four endpoints. The first implementation pass cached the now-unused monolithic endpoint and therefore had no effect.

### No mobile changes required

Verified in the app source, not assumed:

- Each split response already carries its own cursor — `ResponseSyncedHouseholds.lastSyncTime`, and equivalents for the other three (`ResponseInitialDownload.kt`).
- The app persists one watermark per slice and a combined one (`OfflineSyncRepository.persistEntityLastSyncTimes`, ~line 949): `HOUSEHOLDS_LAST_SYNCED`, `MEMBERS_LAST_SYNCED`, `PREGNANCY_INFO_LAST_SYNCED`, `FOLLOW_UPS_LAST_SYNCED`, plus `SERVER_LAST_SYNCED` = **min** of the four.
- The app reads its cursor from the response body and echoes it back on the next sync. It never uses device time.

So the app cannot tell whether bytes came from a file or a live query, and all work is backend-side.

**Load-bearing backend obligation:** `putLastSyncTime` only stores a **non-blank** value. On a genuine first sync there is no prior watermark, so a cached response that omitted `lastSyncTime` would cause nothing to be stored, `hasCompletedServerSync()` would stay false, and the app would treat the next launch as another first sync — a **permanent re-sync loop**, which is worse than being slow. Every cached slice must carry a non-blank `lastSyncTime` equal to that slice's generation time.

---

## Design

### Generation

A nightly cron in `offline-service` (`PreSyncScheduler`, `@Scheduled` + ShedLock `@SchedulerLock`) walks the active user base in pages and, per user, builds and stores the payload.

Runs for **every eligible user each run**, not only users who have never synced — because first sync recurs (see Problem). Freshness is not the goal of the run: a file served stale hands the client the cursor embedded in it, so the app's own follow-up incremental sync closes the gap regardless of the file's age. The run exists to make sure a usable (correct-scope) file *exists*, not to keep it minute-fresh.

**Refresh strategy (`PRE_SYNC_REFRESH_STRATEGY`)** decides how much work each run does:

- **`LAZY` (default).** A slice is regenerated only when it is missing, its owner's scope (villages/role/app) changed, or the full-rebuild interval elapsed; otherwise it is left in place and served stale. Most users are not about to do a first sync on any given day, so the run touches FHIR only for the users who genuinely need a new file plus the periodic full recreate — avoiding a nightly full-user-base assembly that would otherwise be pure waste. The serve path additionally re-checks the file's village scope against the incoming request and falls back to live assembly if they diverge, so a scope change is never served stale even between runs.
- **`PROACTIVE`.** Past a short freshness window every slice is refreshed with a delta merge each run (fetch a delta using the stored file's generation time as the cursor and merge it into the existing payload). Keeps the follow-up delta minimal at the cost of nightly FHIR load across the whole user base.

### Full rebuild is required, not optional

A delta response **cannot express a deletion**. Every query applies its `is_deleted = false` / `active` filter on the same predicate that would have surfaced the change, so a removed record silently stops appearing rather than arriving as a tombstone. Verified case by case:

| Case | Reachable? | Visible in delta? | Handling |
|---|---|---|---|
| Household deleted/deactivated | **No — unrepresentable.** `FhirMapper.setGroup` hardcodes `group.setActive(TRUE)`; `HouseholdDTO` has no active/deleted field; zero `HTTPVerb.DELETE` in `fhir-mapper`; no delete endpoint | n/a | nothing to do |
| Member deactivated (`isActive=false`) | Yes — common (death; via mobile upload, Tele Support "Died", `/patient/delete`) | **Yes.** No `active=` filter on the member query, the write is a PUT so `_lastUpdated` bumps | apply flag, retain record |
| Follow-up soft-deleted | **Yes — very common.** Every assessment / BP / glucose / screening supersedes the member's prior open register via `oldCallRegister.setDeleted(TRUE)` | **No.** `isDeleted=false` is unconditional, and the supersede sets `isDeleted` **and** `isCompleted` together | solved structurally, see below |
| Household/member moved to another village | Yes (ordinary update rewrites `VILLAGE_SYSTEM_URL` in place) | **No.** Identifier stops matching the old village | corrected at full rebuild |
| User's own assignment revoked | Yes (`ss_sub_village` soft delete) | **No** — no resource is written | scope-hash diff forces rebuild |

FHIR version metadata is **not** a way around this: `_history` has no batch form (one request per resource) and cannot use the paging helper, and `Provenance` no longer records the *kind* of change (`agent.role` / per-target `activity` were removed in UHIS-2091).

For reference, the mobile client's own defence against accumulated drift is a full wipe of all local tables on every first sync (`OfflineSyncRepository`, ~lines 250-265). The pre-generated file is the thing that never gets wiped — hence a periodic rebuild.

Rebuild triggers:

1. no usable file yet;
2. scope snapshot changed (assigned sub-villages, role, or appType differ from the stored snapshot) — a delta is computed against the *current* scope while the file holds the old one, so no sequence of deltas can remove what no longer belongs;
3. `lastFullRebuildAt` older than the configured interval (**default 7 days**) — this interval directly bounds how long a record that left a user's scope can survive in a first-sync payload, so it is the knob to tighten if a week is too generous for clinical data.

### Merge rules

| Collection | Identity | Action |
|---|---|---|
| `households` | `id` (FHIR Group id) | upsert |
| `members` | `id` | upsert; **retain** `isActive=false` records (a fresh pull includes them too; the app stores them and filters at read time) |
| `followUps` | — | **wholesale replace** with the delta filtered to `isCompleted = false` |
| `pregnancyInfos` | composite `(householdMemberId, pregnancyEpisodeId)` | upsert — episode id alone is not unique across members |
| `patientDetails` | `id` | upsert |
| `ancResults` | `memberId` | replace per-member blob |
| `followUpCriteria` | singleton | wholesale replace |
| `householdSequence`, `householdMemberSequence` | — | ignore; never populated by this endpoint |

**Why follow-ups are replaced, not merged** — this removes the largest drift source with no new API surface. `CallRegisterRepository.INCREMENTAL_SYNC_WINDOW`'s third OR arm (`OR (isCompleted is null or isCompleted = false)`) means an incremental response already contains *every currently-open, non-deleted, date-eligible* register, not just recently-touched ones — because a follow-up falls due through the passage of time, which never touches the row. That set, filtered to not-completed, **is** what a full pull returns. Replacing therefore drops soft-deleted and completed registers automatically.

Merge must enforce key uniqueness itself: the mobile `HouseholdEntity` has no unique index on `fhir_id`, so a duplicated id in the payload would be silently resolved to an arbitrary one rather than rejected.

### Serving

On a request whose `lastSyncTime` is null (first sync) and which has a real user session, the endpoint looks up the user's stored file and streams the pre-gzipped bytes straight through — no deserialize, no re-gzip. The endpoint already sends `Content-Encoding: gzip`, so framing is identical to a live response.

Gating on `lastSyncTime == null` matters: the same endpoints serve incremental syncs, and handing a whole-payload snapshot to an incremental request would resend everything and move the client's cursor backwards.

On a cache miss it falls through to live assembly exactly as today, then persists that result off the request thread (best effort) so the next first sync for that user benefits. A slow or failed upload must never delay or fail the response.

### Storage

Object storage, keyed per user. A `local` filesystem provider exists alongside `s3` (`app.storage.provider`) for local testing without a bucket.

Files are never handed to the device directly — no presigned URLs. The bucket stays private and bytes are streamed through the existing authenticated endpoint. Rejected alternatives: presigned/direct download (needs a mobile change, puts PHI behind URL-embedded credentials, bypasses the auth filter and tenant checks) and webhook/push notification of readiness (wrong direction — first sync is triggered by client-local state, and a missing file is a silent fallback, not a failure).

`s3` + a DB row rather than in-process memory because the writer (cron) and reader (request) are different processes and `offline-service` runs multiple replicas; an in-memory file would be invisible to a request routed elsewhere and lost on restart.

### Scoping — the sharpest trap in this work

The ids the sync API calls `villageIds` are **`sub_village` ids**, not `village` ids. These are separate tables with separate id sequences (`sub_village` has its own `village_id` FK to `village`). FHIR household and member resources carry `VILLAGE_SYSTEM_URL` identifiers built from the **sub-village** id.

Passing `user_village.village_id` produces a request that matches no data at all and yields **a payload of empty collections rather than an error**.

Correct source is the explicit Shasthya Shebika assignment: `user` → `shasthya_shebika.shasthya_kormi_id` → `ss_sub_village.sub_village_id`.

Verified against a real user: the app sent 12 sub-village ids; the SS-assignment chain returned exactly those 12, while "all sub-villages under the user's assigned village" returned 23. **Widening to the village would have exposed 11 sub-villages of patient records the user is not assigned to.**

### FHIR district partitioning

The cron has no per-user session, so downstream calls authenticate as the shared JOB_USER, which has no meaningful district of its own. `fhir-mapper` partitions FHIR reads by the caller's district, and an unpartitioned read (`/fhir/_ALL/...`) matches nothing.

The existing mechanism must be used: publish the target user's id in `AsyncSpiceUserContextHolder`, which `FeignConfig`'s interceptor attaches as `HEADER_SPICE_USER_ID`; `fhir-mapper`'s `JobUserDistrictOverrideFilter` resolves that to the real user's district.

**That holder is a `ThreadLocal`, and payload assembly fans its downstream calls onto `CompletableFuture` pool threads, which do not inherit it.** The existing offline-sync queue consumer does not hit this because it calls spice-service synchronously on its own thread. The value must be propagated onto the worker threads explicitly, or the header is silently omitted and every FHIR-backed collection comes back empty.

### Other constraints worth recording

- `BaseEntity.createdBy` is a field initializer resolved from `UserContextHolder` at construction, so it evaluates to `0` on a scheduler thread. Background-written rows must carry the target user explicitly rather than relying on audit columns.
- Roles scoped by creating user rather than by village (PO / FO / CHCP) produce no assignment rows and get no pre-generated file; they fall back to live assembly. The feature covers the village-scoped CHW population.
- The nightly cost is dominated by the per-user read-modify-write cycle (download → gunzip → deserialize → merge → re-serialize → gzip → upload) on payloads that have historically reached 10-80 MB. Two skips reduce it: a delta that cannot change the file at all (no read or write), and a merge that produces content identical to what is stored (no upload). The second is the common case, because unchanged re-emitted follow-ups merge to an identical payload.

---

## Current status

Implemented and unit-tested (223 tests green) in `offline-service`:

- `pre_sync_file` table, entity, repository (migration `V2026_09_09_000__CREATE_PRE_SYNC_FILE_TABLE.sql`)
- `PreSyncScheduler` — cron + ShedLock, paged user walk, bounded concurrency, per-user error isolation, plus a username allow-list and inter-user delay for local soak testing
- `PreSyncPayloadMerger` — the merge rules above
- payload assembly extracted so both the request path and the cron share it
- `refreshPreSyncFile` — rebuild-vs-refresh decision, freshness/no-op/unchanged skips, failure recording
- storage abstraction with `s3` and `local` providers
- sub-village scoping fix and `ThreadLocal` propagation fix

**Open issue under investigation:** files generate, and Postgres-backed `followUps` populate correctly, but the FHIR-backed collections (`households`, `members`, `pregnancyInfos`) still come back empty. The split is exactly along Postgres vs FHIR, which isolates it to the FHIR path — either the district partition or the identifier value. Next diagnostic is the `fhir-mapper` request URL from a generation run: `fhir/_ALL/...` means the spice-user-id header still is not arriving (including the possibility that `spice-service` does not forward it for job-originated calls); `fhir/<district>/...` with zero entries means the identifier value passed is not what FHIR indexes on.

---

## Pending work

1. **Port the cache to the four split endpoints.** Not a move of a few lines:
   - the split endpoints call different downstream methods (`getHouseholdListV2`, `getHouseholdMemberListV2`, `getPregnancyInfoByVillagesV2`, `getFollowUpListV2`) than the monolithic assembly does, so generation must go through the V2 methods or cached bytes will not match what the endpoint would return;
   - one file **per user per collection**, so `pre_sync_file` uniqueness moves from `username` to `(username, collection)` — follow-up migration;
   - four serve paths plus four controller branches for gzip pass-through.
2. **Guarantee a non-blank `lastSyncTime` in every cached slice**, with a test (re-sync-loop risk above).
3. **Retire the dead cache path** on `/fetch-synced-data` — no caller remains in the monorepo or the app.
4. **Runtime verification** of the parts unit tests cannot cover: the native enumeration query, district-scoped FHIR reads, populated files.
5. Decide whether to cache `member-assessment-history` — it runs strictly after the four, so it adds directly to wall time, and it is currently not even logged server-side (a blind spot in timings).
6. Guard against silent empty payloads: treat a full rebuild that yields zero households **and** zero members as suspect and mark the row failed rather than publishing an empty file. Both scoping bugs so far were invisible precisely because the job wrote an empty file and reported success.
7. Ops: object-storage lifecycle rule on the `pre-sync/` prefix (~30 days) for users who go inactive.
8. Next iteration: event-driven invalidation when a household/member is reassigned to another village. The hook belongs on the household update path (where the identifier is rewritten), not in the Admin UI, so field-originated edits cannot bypass it. Note the *user's own* assignment change is already covered by the scope-hash diff.

---

## Expectation (definition of done)

**Functional**

1. A first-time sync for a user with a current pre-generated file is served from that file: the four split endpoints stream stored bytes, and no downstream assembly calls are made for those collections.
2. The payload served matches what live assembly would have returned for the same user and scope — same collections, same shape, correctly scoped to the user's assigned sub-villages and no more.
3. Every served slice carries a non-blank `lastSyncTime` equal to that slice's generation time, so the app stores a watermark and its automatic follow-up incremental sync closes the gap between generation and app open. No re-sync loop.
4. A cache miss (no file, unusable file, non-first sync, no user session) falls through to live assembly and returns a correct response.
5. The nightly job is idempotent, isolates per-user failures, and leaves a previously good file servable when a refresh fails.
6. Scope change (assigned sub-villages, role, appType) forces a full rebuild rather than merging onto an invalid baseline.

**Performance** — the actual acceptance bar

7. Measured first-sync wall time on a real device drops materially from the ~2-minute baseline. Because the app waits on `max(four concurrent calls)` and then `member-assessment-history` and the local persist, the target must be set against measured per-phase timings, not assumed. Measurement sources: server-side per-endpoint duration from `offline_sync_log` (`updated_at - created_at`, per `method_name`) and the app's own phase logs (Timber tag `bug_n_bug`).
8. Nightly run completes inside its window for the production user count, with per-run counters (processed / skipped / merged / rebuilt / failed) logged, and without behaving like a burst of concurrent full syncs against `spice-service` and FHIR.

**Safety**

9. No user is ever served records outside their assigned scope. This is the highest-consequence requirement — it is patient data, and the over-exposure failure mode is silent.
10. Files are never publicly reachable and are never handed to devices directly; access stays brokered through the authenticated endpoint.
11. A scoping or auth regression cannot silently publish an empty or wrong-scoped file and report success.

**Not in scope**

- Any change to the mobile app.
- Pre-generated files for roles not scoped by village assignment (PO / FO / CHCP) — they continue to use live assembly.
- Event-driven invalidation on household village reassignment (next iteration; periodic rebuild covers it meanwhile).

---

## Configuration / rollout

Two independent switches. Ship with **both off** until object storage is validated; then enable serve first, then the nightly job.

| Variable | Default | Purpose |
|---|---|---|
| `PRE_SYNC_SERVE_ENABLED` | `false` | **Client-facing kill switch.** When `false`, first sync never reads or writes the bucket — always the proven live API assembly. Set `true` once S3/GCS works; set `false` again during a bucket/auth outage so users are never stranded. |
| `PRE_SYNC_SCHEDULING_ENABLED` | `false` | **Nightly generator.** When `false`, no cron uploads. Independent of serve: you can serve already-built files with the scheduler still off (request-path persist can refill files when serve is on). |
| `PRE_SYNC_CRON` | `0 0 2 * * *` | schedule (set to `0 * * * * *` for local testing) |
| `PRE_SYNC_REFRESH_STRATEGY` | `LAZY` | `LAZY` (rebuild only when missing/scope-changed/interval-elapsed, serve stale otherwise) or `PROACTIVE` (delta-merge every run) |
| `PRE_SYNC_FULL_REBUILD_INTERVAL_DAYS` | `30` | periodic full recreate: drops out-of-scope records/tombstones and bounds the follow-up delta size |
| `PRE_SYNC_FRESHNESS_WINDOW_HOURS` | `20` | `PROACTIVE` only: idempotence guard against overlapping/re-runs |
| `PRE_SYNC_PAGE_SIZE` | `100` | user-walk page size |
| `PRE_SYNC_CONCURRENCY` | `5` | users generated in parallel |
| `PRE_SYNC_SLICE_RETRY_MAX_ATTEMPTS` | `3` | attempts per slice before it is marked `FAILED`; only transient downstream failures (5xx / connection errors, e.g. a fhirserver bounce mid-run) are retried, a 4xx fails fast. `1` disables retry |
| `PRE_SYNC_SLICE_RETRY_BACKOFF_MS` | `2000` | base backoff between retries; doubles each attempt (2s, 4s, …) |
| `OFFLINE_STORAGE_PROVIDER` | `s3` | `s3` (AWS), `gcs` (GCP / GKE via ADC), or `local` (filesystem) |
| `OFFLINE_STORAGE_LOCAL_PATH` | `/log/s3-local` | base path for the `local` provider only (ignored for `s3` / `gcs`) |
| `BUCKET_NAME` | — | bucket name for both `s3` and `gcs` providers (same as spice-service; `S3_BUCKET_NAME` is a fallback) |
| `PRE_SYNC_BUCKET_FOLDER` | `pre-sync/` | key prefix |
| `SHEDLOCK_OUTBOUND_START` / `_STOP` | — | lock durations; previously unused keys, now consumed |

**Incident playbook (bucket/auth broken):** set `PRE_SYNC_SERVE_ENABLED=false` (immediate live fallback) and `PRE_SYNC_SCHEDULING_ENABLED=false` (stop new uploads). No deploy of alternate code required.

**Object storage (S3 / GCS / local):** `ObjectStorageService` interface with `S3ObjectStorageService`, `GcsObjectStorageService`, and `LocalObjectStorageService`, selected by `OFFLINE_STORAGE_PROVIDER` via `ObjectStorageConfig` (same Strategy pattern as spice `AnalyticsStorageService`). `HelperService` keeps hash/consent helpers and delegates upload/get/exists to the active storage bean.

**Object-key naming:** `FieldConstants.CLOUD_BUCKET_KEY` maps to DB column `s3_key` (unchanged). The Java field on `PreSyncFile` is `cloudBucketKey` — provider-neutral for S3 and GCS.

**Soft-delete + unique index:** upsert looks up `(username, collection)` **including** soft-deleted rows and revives them. Soft-deleting alone then inserting a new row violates `idx_pre_sync_file_username_collection_unique`.

Note the scheduler is `@ConditionalOnProperty` without `havingValue`, so the property must be present and not `false` for the bean to exist.

**Retesting locally:** clear `pre_sync_file` first (prefer hard-delete, or rely on revive-on-upsert). With serve on and empty cache, first sync is live + request-path persist; a second first sync (`lastSyncTime` null) should log `Serving pre-generated sync slice` and `sync_mode=PreGenerated`.

---

## Sub-task draft (parent: UHIS-2360) — operational safety & cloud storage

> Paste into Jira as a **Sub-task** under [UHIS-2360](https://mdtlabs.atlassian.net/browse/UHIS-2360).

### Summary
Pre-sync operational safety: serve kill switch (default off), GCS storage provider, cloud-neutral object key constant, soft-delete upsert revive

### Type
Sub-task

### Parent
UHIS-2360

### Description
Hardening follow-ups for first-tile file-based sync so production can ship safely and run on GCP as well as AWS.

**1. Serve kill switch (`PRE_SYNC_SERVE_ENABLED`, default `false`)**
- When false: first sync never reads/writes the bucket; always live API assembly (proven path).
- When true: serve gzipped pre-generated slices when present; request-path persist after live miss.
- Independent of `PRE_SYNC_SCHEDULING_ENABLED` (nightly job).
- Verified locally: serve off → live Success, no file I/O; serve on → `sync_mode=PreGenerated` after files exist.

**2. GCS object storage (`OFFLINE_STORAGE_PROVIDER=gcs`)**
- Mirror spice-service pattern: conditional `GcsConfig` (ADC / `GOOGLE_APPLICATION_CREDENTIALS`), `HelperService` branches for upload/get/exists.
- `AwsS3Config` only loads for `s3` (default); skipped for `gcs` / `local`.
- Bucket configured via `BUCKET_NAME` (preferred) or `S3_BUCKET_NAME` (fallback). `OFFLINE_STORAGE_LOCAL_PATH` is local-only.

**3. Cloud-neutral constant**
- `FieldConstants.S3_KEY` → `CLOUD_BUCKET_KEY` (value remains `s3_key` for DB compatibility).
- Entity field `PreSyncFile.cloudBucketKey`.

**4. Soft-delete upsert revive**
- Unique index on `(username, collection)` ignores `is_deleted`.
- Upsert uses `findByUsernameAndCollection` (incl. deleted) and sets `is_deleted=false` so request-path / scheduler store does not fail after a soft clear.

### Repos
- offline-service (`feature/uhis-2361`)
- common-service (`feature/uhis-2361`)
- user-service (`feature/uhis-2361` — env.example / compose wiring)

### Acceptance criteria
- [ ] Defaults: `PRE_SYNC_SERVE_ENABLED=false`, `PRE_SYNC_SCHEDULING_ENABLED=false`
- [ ] Serve false → no `Checking if the file exists` / no `Pre-sync slice stored`; sync still Success via live path
- [ ] Serve true + files present → `Serving pre-generated sync slice` and `sync_mode=PreGenerated`
- [ ] `OFFLINE_STORAGE_PROVIDER=gcs` documented; unit coverage for GCS HelperService path
- [ ] Soft-deleted `pre_sync_file` row is revived on upsert (no unique-constraint error)
- [ ] Docs (`PRE_SYNC_FIRST_TIME_SYNC_TICKET.md`) describe both switches and incident playbook

### Out of scope
- Mobile village-list alignment (UHIS-2494): deferred — product not fully approved. Pre-gen includes inactive (non-deleted) SS assignments to match current mobile scope.
- Enabling serve/scheduler in training/prod (ops rollout after storage validation)

---

## Verification plan

- **Unit** — cache hit makes no downstream calls; cache miss assembles and persists; upload failure still returns a good response; incremental sync bypasses the cache; rebuild-vs-merge decision on each trigger; merge rules including the follow-up replacement and retained deactivated members; the target user reaching the threads that make downstream calls (this one fails without the propagation fix, which is what makes it a real regression test); serve-disabled forces live assembly even when a file exists; soft-deleted row revive on upsert.
- **Integration / manual** — trigger the job; confirm a `SUCCESS` row and a populated file; call a split endpoint with `lastSyncTime` null and confirm a fast response, correct contents, and `lastSyncTime` equal to the row's generation time; change underlying data and confirm the app's follow-up incremental sync picks it up; record an assessment for a member with an open follow-up and confirm the superseded follow-up disappears from the file (the highest-frequency removal case); mark a member deceased and confirm the record is retained with `isActive=false`; reassign a user's sub-villages and confirm a full rebuild with no records from the old scope surviving; flip `PRE_SYNC_SERVE_ENABLED` off/on and confirm live vs file paths.
- **Capacity** — run against a production-like user count and record wall time, peak memory, and downstream error rates for both a normal incremental night and a rebuild night.
