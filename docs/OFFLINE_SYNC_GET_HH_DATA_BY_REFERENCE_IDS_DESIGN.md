# Offline Service Design: `get-hh-data-by-referenceIds`

## Objective

Add a new API in `offline-service` (similar placement to `/offline-sync/fetch-synced-data`) to fetch household and member linkage details for multiple `referenceId` values in one request. Each input id is resolved using the row **type** in `offline_sync` (`HouseholdMember` vs `Household`), not a separate request field.

## Existing API Analysis (`/offline-sync/fetch-synced-data`)

- **Controller entrypoint**: `OfflineSyncController` under `/offline-sync`.
- **Service flow**: `OfflineSyncService.fetchSyncedData(RequestDTO)`.
- **Behavior**: fan-out parallel calls to downstream APIs (Spice/CQL), aggregate into `OfflineSyncResponseDTO`, gzip response at controller level.
- **Logging**: request/response logging via `OfflineSyncLog` for traceability.
- **Observation for new API**: the new endpoint should follow the same layering (Controller -> Service -> Repository), but this use case should read from local `offline_sync` table only and avoid external service calls.

## New API Requirement

### Endpoint

- **Method**: `POST`
- **Path**: `/offline-sync/get-hh-data-by-referenceIds`

### Request

Array of **reference IDs** (strings). An id may refer to a **household member** or a **household**; the implementation looks up `offline_sync.reference_id` and uses `offline_sync.type` to decide behaviour.

**Constraint:** IDs must **not** contain a comma (`,`), because the repository passes them to PostgreSQL as a **comma-separated single string** (`string_to_array(:referenceIds, ',')`). The service builds that string with `String.join(",", normalizedReferenceIds)`.

Example:

```json
{
  "referenceIds": [
    "HM-REF-1001",
    "HM-REF-1002",
    "HM-REF-1003"
  ]
}
```

### Response

Array of objects (one row per input id, same order). Fields:

| Situation | `referenceId` | `householdReferenceId` | `memberId` | `householdId` |
|-----------|---------------|-------------------------|------------|-----------------|
| Input matches **`HouseholdMember`** (`offline_sync.type = 'HouseholdMember'`, latest `id` if duplicates) | input id | `request_data ->> 'householdReferenceId'` | that row’s `fhir_id` | `fhir_id` of `Household` row whose `reference_id` equals that JSON value |
| Input matches **`Household`** only (no member row for that id) | input id | **same as** `referenceId` | **`null`** | that household row’s `fhir_id` |
| No matching row | input id | `null` | `null` | `null` |

**Precedence:** If both a `HouseholdMember` and a `Household` row existed for the same `reference_id` (data anomaly), the **member** branch wins; the household-only join is skipped when a member row exists.

Example (mixed member + household ids):

```json
[
  {
    "referenceId": "HM-REF-1001",
    "householdReferenceId": "HH-REF-9001",
    "memberId": "fhir-member-123",
    "householdId": "fhir-household-456"
  },
  {
    "referenceId": "HH-REF-9001",
    "householdReferenceId": "HH-REF-9001",
    "memberId": null,
    "householdId": "fhir-household-456"
  }
]
```

### Sample `curl` (aligned with `fetch-synced-data`)

Use the **same gateway base URL and header set** as `fetch-synced-data`. Only the **path** and **JSON body** change.

**Headers (same as `fetch-synced-data` where applicable)**

| Header | Required | Notes |
|--------|----------|--------|
| `Authorization` | Yes | `Bearer <token>` — same auth flow as other offline-service APIs. |
| `client` | Yes | e.g. `mob` — must match what `AuthenticationFilter` / gateway expect. |
| `App-Version` | Yes | Same convention as mobile (e.g. `1.0.0`). |
| `organizationId` | Yes | Same as existing calls (e.g. `13`). |
| `tenantId` | Yes | Same as existing calls (e.g. `12`). |
| `Content-Type` | Yes | `application/json`. |
| `Cookie` | No | Only relevant for browser sessions; **omit** for mobile/API clients unless your stack requires it. |

**Path**

- Full URL pattern: `{base}/offline-service/offline-sync/get-hh-data-by-referenceIds`
- Example base: `https://spice-dev-backend.uhis.labsplatform.com`

**Body (differs from `fetch-synced-data`)**

- **Required:** `referenceIds` — array of strings (member and/or household reference IDs; type comes from `offline_sync`).
- **Do not send** `fetch-synced-data`-specific fields for this API unless you extend the DTO for logging/audit: `villageIds`, `appType`, `userId`, `lastSyncTime`, `currentSyncTime`, etc. are **not** used for resolving `offline_sync` rows.
- **Optional (recommended if you add `OfflineSyncLog` for this endpoint):** mirror optional metadata from create/fetch flows so logs stay consistent — e.g. `appVersionName`, `deviceId`, `syncMode` — only if the implementation maps them into `logOfflineSync` / `OfflineSyncLog`.

Example `curl`:

```bash
curl --location 'https://spice-dev-backend.uhis.labsplatform.com/offline-service/offline-sync/get-hh-data-by-referenceIds' \
  --header 'client: mob' \
  --header 'App-Version: 1.0.0' \
  --header 'organizationId: 13' \
  --header 'tenantId: 12' \
  --header 'Authorization: Bearer <replace-with-valid-token>' \
  --header 'Content-Type: application/json' \
  --data '{
    "referenceIds": [
      "HM-REF-1001",
      "HM-REF-1002"
    ]
  }'
```

**Response shape vs `fetch-synced-data`**

- `fetch-synced-data` sets **`Content-Encoding: gzip`** and streams a large `OfflineSyncResponseDTO` JSON payload.
- This new API returns a **normal JSON array** of objects (no gzip in the current design) unless you explicitly match `fetch-synced-data` behavior in the controller.
- Clients should expect **`application/json`** and parse the array directly (no gzip decode step unless you add it).

## Optimized Query (Single Call for Multiple IDs)

Use one native SQL query. The JPA layer binds **one parameter** `:referenceIds` as a **comma-separated string**; SQL splits with `string_to_array(:referenceIds, ',')`, trims each token, drops empties, and preserves order via `WITH ORDINALITY`.

For each input row, `LEFT JOIN LATERAL ... ORDER BY id DESC LIMIT 1` picks the latest matching `offline_sync` row for that `reference_id` (member, household-by-input, or household-by-JSON) without scanning the whole table. **Do not** pre-materialize all `HouseholdMember` / `Household` rows in CTEs: that forces huge intermediate results and can make mixed valid/invalid ID batches appear to “hang” while the planner works on massive joins.

```sql
WITH input_refs AS (
    SELECT trim(ref_id) AS ref_id, ord
    FROM unnest(string_to_array(:referenceIds, ',')) WITH ORDINALITY AS t(ref_id, ord)
    WHERE trim(ref_id) <> ''
)
SELECT
    i.ref_id AS referenceId,
    CASE
        WHEN m.reference_id IS NOT NULL
            THEN m.request_data ->> 'householdReferenceId'
        WHEN m.reference_id IS NULL AND hh_input.reference_id IS NOT NULL
            THEN i.ref_id
        ELSE NULL
    END AS householdReferenceId,
    CASE
        WHEN m.reference_id IS NOT NULL THEN m.fhir_id
        ELSE NULL
    END AS memberId,
    CASE
        WHEN m.reference_id IS NOT NULL THEN hh_member.fhir_id
        WHEN m.reference_id IS NULL AND hh_input.reference_id IS NOT NULL THEN hh_input.fhir_id
        ELSE NULL
    END AS householdId
FROM input_refs i
LEFT JOIN LATERAL (
    SELECT reference_id, fhir_id, request_data
    FROM offline_sync m
    WHERE m.reference_id = i.ref_id
      AND m.type = 'HouseholdMember'
      AND m.is_deleted = false
    ORDER BY m.id DESC
    LIMIT 1
) m ON true
LEFT JOIN LATERAL (
    SELECT reference_id, fhir_id
    FROM offline_sync h
    WHERE h.reference_id = i.ref_id
      AND h.type = 'Household'
      AND h.is_deleted = false
      AND m.reference_id IS NULL
    ORDER BY h.id DESC
    LIMIT 1
) hh_input ON true
LEFT JOIN LATERAL (
    SELECT fhir_id
    FROM offline_sync hh
    WHERE m.reference_id IS NOT NULL
      AND hh.reference_id = (m.request_data ->> 'householdReferenceId')
      AND hh.type = 'Household'
      AND hh.is_deleted = false
    ORDER BY hh.id DESC
    LIMIT 1
) hh_member ON true
ORDER BY i.ord;
```

**Service layer:** normalize `List<String>` (trim, drop blanks), then `String.join(",", list)` before calling the repository.

### Why this is optimized

- Single DB roundtrip for all input IDs.
- Avoids N+1 queries from the application.
- Work is **scoped to each input id** via lateral subqueries (index seeks on `(type, reference_id, is_deleted)`), not full-table `DISTINCT ON` aggregates over all members/households.
- Preserves request order.
- Every input id yields one output row; nullable fields when data is missing.

## Step-by-Step Code Changes

## 1) Add request DTO for endpoint payload

Create: `offline-service/src/main/java/.../common/dto/ReferenceIdsRequestDTO.java`

- Field: `List<String> referenceIds`
- Validation (recommended): non-null, non-empty.

## 2) Add response DTO

Create: `offline-service/src/main/java/.../common/dto/HouseholdMemberReferenceDataDTO.java`

Fields:
- `String referenceId`
- `String householdReferenceId`
- `String memberId`
- `String householdId`

## 3) Add repository projection interface (or mapping DTO)

Create: `offline-service/src/main/java/.../offlinesync/repository/projection/HouseholdMemberReferenceDataProjection.java`

Methods:
- `String getReferenceId()`
- `String getHouseholdReferenceId()`
- `String getMemberId()`
- `String getHouseholdId()`

## 4) Add native repository query in `OfflineSyncRepository`

Add method:
- input: **single `String`** — comma-separated reference IDs (`@Param("referenceIds") String referenceIds`)
- output: `List<HouseholdMemberReferenceDataProjection>`

Add query constant and `@Query(value = ..., nativeQuery = true)`.

Note:
- Duplicate `reference_id` rows per type are handled in SQL with **`DISTINCT ON (reference_id) ... ORDER BY reference_id, id DESC`** (latest `id`).
- **Do not** use commas inside a reference id value (delimiter collision with `string_to_array`).

## 5) Add service contract

In `OfflineSyncService`:
- `List<HouseholdMemberReferenceDataDTO> getHhDataByReferenceIds(List<String> referenceIds);`

## 6) Implement service method in `OfflineSyncServiceImpl`

Flow:
- Validate input list.
- Optionally trim/normalize and remove blanks.
- Call repository bulk query once.
- Map projection -> DTO list.
- Return ordered output list.

Error handling:
- Throw `DataNotAcceptableException` for invalid payload.
- Return empty list for valid empty result set from DB.

## 7) Add controller endpoint

In `OfflineSyncController`:

- `@PostMapping("/get-hh-data-by-referenceIds")`
- Request body: `ReferenceIdsRequestDTO`
- Response: `List<HouseholdMemberReferenceDataDTO>`
- Delegate to service.

This keeps endpoint style consistent with current `/offline-sync/*` APIs.

## 8) Optional constants additions

If codebase convention requires constants for JSON keys and endpoint labels, add:
- `REFERENCE_IDS`
- `HOUSEHOLD_REFERENCE_ID`

## 9) Add tests

### Repository test
- Verify SQL mapping for:
  - happy path
  - missing household member row
  - missing household row
  - multiple IDs preserving input order

### Service test
- invalid input handling
- correct mapping from projection to DTO

### Controller test
- endpoint contract (`POST /offline-sync/get-hh-data-by-referenceIds`)
- status + payload shape

## 10) API docs update

Update API documentation (if Swagger/OpenAPI or markdown docs exist):
- request schema
- response schema
- sample payloads
- null behavior when mapping not found

## 11) Add API permission mapping (`api_role_permission`)

Since this is a new endpoint, add a row in `api_role_permission` so authorization works in runtime.

- Method: `POST`
- API: `/offline-sync/get-hh-data-by-referenceIds`
- Type: `API_PERMISSION` (not `OPEN_URI`)
- Service name: `OFFLINE_SERVICE`
- Roles: as per offline sync access policy (typically the same roles currently allowed for other `/offline-sync/*` secured APIs)

### Which microservice needs this change

- **DB migration file should be created in**: `user-service/user-service`
- **Reason**: `api_role_permission` migrations are maintained in `user-service` migration scripts, while `offline-service` only consumes permissions using `serviceName = OFFLINE_SERVICE` in security configuration.

### Migration script guidance

Create a new migration under:
- `user-service/user-service/src/main/resources/db/migration`

Use an idempotent insert pattern (`WHERE NOT EXISTS`) like existing migrations, for example:

```sql
INSERT INTO api_role_permission (method, api, roles, type, service_name, is_active, is_deleted, created_by, updated_by, created_at, updated_at)
SELECT 'POST', '/offline-sync/get-hh-data-by-referenceIds', ARRAY['SUPER_ADMIN']::VARCHAR[], 'API_PERMISSION', 'OFFLINE_SERVICE', true, false, 1, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
WHERE NOT EXISTS (
    SELECT 1
    FROM api_role_permission
    WHERE method = 'POST'
      AND api = '/offline-sync/get-hh-data-by-referenceIds'
      AND service_name = 'OFFLINE_SERVICE'
      AND type = 'API_PERMISSION'
      AND is_deleted = false
);
```

Replace `ARRAY['SUPER_ADMIN']` with the final approved role set for this API.

## Edge Cases and Decisions to Confirm

- **Duplicates in request**: return duplicate rows in same order (recommended), or deduplicate?
- **Missing records**: return row with null fields (recommended) vs omit?
- **Data ambiguity**: if multiple `offline_sync` rows exist for same `(reference_id, type)`, choose latest by `id` or `updated_at`.

## Suggested Indexes (if not already present)

For large `offline_sync` volume, confirm/add:

```sql
CREATE INDEX IF NOT EXISTS idx_offline_sync_type_reference_deleted
    ON offline_sync (type, reference_id, is_deleted);
```

Optional expression index (if json lookup grows in other queries):

```sql
CREATE INDEX IF NOT EXISTS idx_offline_sync_request_data_household_ref
    ON offline_sync ((request_data ->> 'householdReferenceId'));
```

For this API specifically, the expression index is usually not required because the second join is on `h.reference_id`.

## Rollout Notes

- Backward compatible: new endpoint only, no existing API behavior change.
- Low risk: read-only query on existing table.
- Performance: bounded mainly by input size and index quality; single query is suitable for batch fetch.
