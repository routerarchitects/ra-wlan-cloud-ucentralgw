# Mango Cloud MDU — OWGW Technical Specification

**Version:** 0.1  |  **Status:** Draft for engineering review  
**Target repository:** `routerarchitects/ra-wlan-cloud-ucentralgw`  
**Requirements baseline:** [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md) (v0.1)  
**Design baseline:** Mango Cloud MDU – Subscriber Lifecycle and Network Activation Design Specification v0.2 (27 November 2026)

---

## Adopted Design Decisions & Defaults

To make this specification implementation-ready without leaving "TBD" gaps, the following baseline decisions are adopted across OWGW, OWPROV, MDU, and OLG interfaces. Items requiring external firmware/service sign-off are explicitly tracked in **Section 12**.

| # | Decision Area | Adopted Baseline | Rationale |
| :--- | :--- | :--- | :--- |
| **D-01** | OLG success semantics `[OLG Sign-Off]` | `result.status.error == 0` strictly means applied; any non-zero error or missing `status` means failed/not applied. | Fixes current OWGW behavior where only `Error == 2` triggers rollback (`MDU-GW-03`, `AC-GW-01`). |
| **D-02** | Post-reboot stale rejection `[OLG Sign-Off]` | OLG persists `lastAppliedUuid` across reboots and rejects `uuid <= lastAppliedUuid`; OWGW also fences stale `uuid`s server-side. | Defense-in-depth across controller restarts, reconnects, and OLG reboots (`MDU-GW-03`, `MDU-GW-07`, `AC-GW-08`). |
| **D-03** | Authoritative `uuid` allocator | OWGW is the sole atomic per-gateway allocator (ignoring `Body.UUID` from OWPROV) and returns allocated `configurationUuid` synchronously. | OWPROV (`SDK_gw.cpp`) currently sends `Utils::Now()`; OWGW already ignores it (`NewUUID = 0`). Atomic DB allocation prevents collisions and clock regression (`MDU-GW-02`, `AC-GW-07`). |
| **D-04** | Optional caller `correlationId` | Accept optional `correlationId` (e.g., `desiredGeneration`/`requestId`) on `POST /configure`; store and echo in Kafka and REST reconciliation. | Non-breaking for existing callers (`MDU-GW-08`) while giving MDU/OWPROV clean end-to-end correlation (`MDU-GW-03`). |
| **D-05** | `LookForUpgrade` `UUID + 2` mutation | Disable `D.UUID = UUID + 2` mutation when durable config history exists; reconcile using stored `(desired_uuid, desired_config)`. | Prevents silent `uuid` drift across reconnects (`MDU-GW-02`, `MDU-GW-06`, `AC-GW-08`). |
| **D-06** | Legacy `unit.configuration_change` | Keep emitting `unit.configuration_change` (only on `Error == 0`, including compressed commands) alongside new events. | Preserves compatibility for non-MDU consumers (`MDU-GW-08`, `AC-GW-06`). |
| **D-07** | Compact Kafka payloads | Emit compact `unit.configuration_applied` / `unit.configuration_failed` events (with `configHash`, not full config JSON). | Avoids `KafkaManagerMaximumPayloadSize()` truncation and credential leakage; MDU uses REST reconciliation for full policy inspection (`MDU-GW-05`, `MDU-GW-08`). |
| **D-08** | Kafka emission scope | Emit `unit.configuration_applied` / `unit.configuration_failed` uniformly for all `configure` commands across sync, async/retry, and compressed paths. | Eliminates special-case branching and `compress_cmd` blind spots. |
| **D-09** | REST reconciliation endpoint | Add `GET /api/v1/device/{serialNumber}/configuration-state` (with optional `?uuid=<N>`) on both external and internal routers. | Preserves `GET /api/v1/device/{serialNumber}` compatibility (`AC-GW-06`) while providing targeted reconciliation (`MDU-GW-05`). |
| **D-10** | Reconciliation data & retention | Return confirmed `applied` config + `pending`/`inFlight` + `?uuid=<N>` lookup; retain last 50 deployments/device plus active `APPLIED` record. | Proves included apartment policy (`MDU-GW-05`) and exposes retry state (`MDU-GW-07`) with bounded DB growth. |
| **D-11** | `POST /configure` HTTP status | Keep `HTTP 200 OK` for queued/pending/applied (unless `?strict=true` or invalid input); always return truthful `status` + `configurationUuid`. | Required for compatibility with `SDK::GW::Device::Configure` (`SDK_gw.cpp`), which checks `ResponseStatus == HTTP_OK`. |
| **D-12** | Concurrent/superseding `configure` | Allow `N+1` to supersede unconfirmed `N` (preserving `N` in history as `SUPERSEDED`); serialize wire RPCs per device via queue. | Supports concurrent MDU apartment activations (`P10`) without parallel RPC races on the OLG (`MDU-GW-07`, `AC-GW-05`). |
| **D-13** | Retry ownership split | OWGW retries transient delivery/disconnect failures using original `configurationUuid` until confirmed, superseded, rejected, or expired; MDU handles workflow backoff. | Aligns with MDU v0.2 Spec §9.2 and prevents duplicate in-flight deployments (`MDU-GW-07`). |

---

## 1. Purpose, Scope & Traceability

### 1.1 Scope & Non-Goals
OWGW (`ra-wlan-cloud-ucentralgw`) owns **reliable, strictly ordered uCentral configuration delivery, retry coordination, truthful OLG application confirmation, Kafka outcome publishing, and REST reconciliation**.

**Explicit Non-Goals (Out of Scope):**
- Do **not** add `configurationRevision` (the existing numeric uCentral `uuid` is the sole ordering identifier).
- Do **not** own commercial entitlement, apartment-to-VLAN/SSID mapping, bandwidth/expiry enforcement, or activation workflow state machines (owned by **MDU**).
- Do **not** compute, merge, or overwrite OWPROV's authoritative desired configuration policy (owned by **OWPROV**).
- Do **not** create a new dashboard UI or billing database.
- Do **not** break existing AP, switch, or non-MDU gateway flows.

### 1.2 Requirements & Acceptance Traceability Matrix

| ID | Summary | Spec Section(s) |
| :--- | :--- | :--- |
| `MDU-GW-01` | Reuse uCentral `configure` path, queue, timeout, retry | §3, §6, §9.1 |
| `MDU-GW-02` | Atomic monotonic `uuid` per gateway; preserve `uuid` + content; queued != applied | §4, §5, §6 |
| `MDU-GW-03` | Truthful OLG apply confirmation; boundary stale rejection incl. post-reboot | §6, §7, §8 |
| `MDU-GW-04` | Kafka `device_event_queue` success/failure events keyed by serial | §8 |
| `MDU-GW-05` | REST reconciliation returning actual applied `uuid` and correlated config | §5, §9.2 |
| `MDU-GW-06` | Durable desired/delivered/applied correlation across restarts; no policy/entitlement ownership | §4, §5, §6 |
| `MDU-GW-07` | Transient failure/reconnect/timeout handling; retry coordination; stale fencing | §6, §7, §9.2 |
| `MDU-GW-08` | Credential/config protection; authorized comms; AP/switch compatibility | §9.2, §10 |
| `AC-GW-01` | Queued/delivered unapplied command never emits success | §6, §8, §11 |
| `AC-GW-02` | Confirmed apply/failure reports serial, `uuid`, config identity | §8, §11 |
| `AC-GW-03` | Missing/ambiguous notification reconciled via REST lookup | §9.2, §11 |
| `AC-GW-04` | Reconnect/timeout/retry never falsely completes or duplicates | §6, §11 |
| `AC-GW-05` | Concurrent/superseding configs remain distinguishable; policy verifiable | §5, §6, §9.2, §11 |
| `AC-GW-06` | Existing AP/switch/gateway workflows remain compatible | §10, §11 |
| `AC-GW-07` | Concurrent/clock-regressing allocation never duplicates/regresses `uuid` | §4, §11 |
| `AC-GW-08` | Retry preserves `uuid`/content; stale config cannot overwrite newer applied | §6, §7, §11 |

---

## 2. Assumptions and Prerequisites

To help reviewers separate **verified codebase capabilities** from **assumptions that still require validation or cross-team sign-off**, this design depends on the following baseline facts and prerequisites.

### 2.1 Confirmed System Capabilities (Verified in Repository)
- **Multi-DB Persistence Layer:** OWGW supports MySQL, PostgreSQL, and SQLite via `Poco::Data` (`src/storage/storage_tables.cpp`) and runs idempotent startup schema creation/migration (`ALTER TABLE`) scripts.
- **Kafka Event Pipeline:** OWGW already publishes keyed device events to `device_event_queue` (`src/GWKafkaEvents.cpp`, `src/framework/KafkaTopics.h`).
- **Dual REST Routers & Auth:** OWGW exposes both external (`RESTAPI_ExtRouter`) and internal service-to-service (`RESTAPI_IntRouter`) routes (`src/RESTAPI/RESTAPI_routers.cpp`) protected by OWSEC JWT / internal service headers.
- **OWPROV Invocation Path:** OWPROV calls `POST /api/v1/device/{SerialNumber}/configure` synchronously (`ra-wlan-cloud-owprov/src/sdks/SDK_gw.cpp`) and expects `HTTP 200 OK`.

### 2.2 Assumptions & Prerequisites Requiring Validation

| ID | Assumption / Prerequisite | Impact if Violated | Validation / Owner |
| :--- | :--- | :--- | :--- |
| **A-01** | **OLG firmware persists `lastAppliedUuid` across reboots and rejects `uuid <= lastAppliedUuid`.** | After an OLG reboot, a delayed older configuration could overwrite a newer applied subscriber policy (`MDU-GW-03`, `MDU-GW-07`). | Unverified locally (OLG repo outside workspace); requires OLG firmware verification & sign-off (§12). |
| **A-02** | **OLG firmware returns `result.status.error == 0` strictly upon committed apply.** | If OLG returns `0` before committing interfaces/QoS or returns non-zero on partial success, OWGW could emit false confirmation (`AC-GW-01`). | Requires OLG firmware verification & sign-off (§12). |
| **A-03** | **OWGW database supports row-level locking / write serialization (`SELECT ... FOR UPDATE` on MySQL/PgSQL, `BEGIN IMMEDIATE` on SQLite) without pool exhaustion.** | Concurrent `POST /configure` requests across replicas could collide, regress `uuid`, or suffer lock-wait timeouts (`AC-GW-07`). | Requires integration & concurrency load testing against target DB backend(s). |
| **A-04** | **OWPROV can consume OWGW's allocated `configurationUuid` and truthful `status` (`"pending"` / `"completed"` / `"failed"`).** | OWPROV/MDU would remain unable to correlate Kafka events or reconciliation results to the deployment it triggered (`MDU-GW-03`, `MDU-GW-05`). | Currently OWPROV generates `Utils::Now()` and ignores response `configurationUuid`; requires OWPROV SDK alignment (§12). |
| **A-05** | **Kafka consumers on `device_event_queue` tolerate new event types (`unit.configuration_applied`, `unit.configuration_failed`) and handle at-least-once delivery.** | Legacy consumers could fail deserialization if strict on unknown `type` values, or MDU could mishandle duplicate events on retry. | Requires confirmation from MDU & existing `device_event_queue` consumer owners (§12). |
| **A-06** | **Existing deployments can migrate cleanly to the extended `Devices` / `CommandList` / `DeviceConfigHistory` schema without losing active config state.** | Pre-existing `UUID`, `Configuration`, `pendingUUID`, or `pendingConfiguration` values could be lost or cause `lastAllocatedUUID` to start below an already-deployed `uuid`. | Requires automated backfill testing and schema-first rolling-upgrade verification during deployment. |
| **A-07** | **OLG maintains reliable UTC time for commercial expiry enforcement.** | While OWGW's `uuid` allocator is immune to clock jumps, MDU absolute UTC expiry enforcement on the OLG depends on valid device time (Design Spec v0.2 §8.1). | Covered at OLG platform level. |

---

## 3. Architecture & Audited Codebase Fix Map

### 3.1 End-to-End Sequence Flow

```mermaid
sequenceDiagram
    participant MDU
    participant OWPROV
    participant OWGW
    participant DB as OWGW DB
    participant OLG
    participant Kafka as Kafka device_event_queue

    MDU->>OWPROV: Activate/update apartment policy
    OWPROV->>OWGW: POST /api/v1/device/{serial}/configure (config, optional correlationId)
    OWGW->>DB: Lock device row; allocate monotonic uuid = MAX(...) + 1
    OWGW->>DB: Persist DeviceConfigHistory (QUEUED) & CommandList; mark older unconfirmed SUPERSEDED
    OWGW-->>OWPROV: 200 OK (configurationUuid, commandUuid, status="pending"|"applied")

    alt OLG connected & idle
        OWGW->>OLG: JSON-RPC configure (uuid, exact config or compress_64)
        OWGW->>DB: Mark DELIVERED
        OLG->>OLG: Validate uuid > lastAppliedUuid; apply & persist lastAppliedUuid
        OLG-->>OWGW: JSON-RPC result (status.error, text)
    else OLG disconnected / timeout
        OWGW->>OWGW: CommandManager retries same (configurationUuid, config) on reconnect
    end

    alt status.error == 0
        OWGW->>DB: Update DeviceConfigHistory -> APPLIED; update Devices.applied_uuid/Configuration
        OWGW->>Kafka: unit.configuration_applied (serial, configurationUuid, configHash, SUCCESS)
    else status.error != 0 or terminal timeout/stale
        OWGW->>DB: Update DeviceConfigHistory -> FAILED / TIMED_OUT / REJECTED_STALE (applied unchanged)
        OWGW->>Kafka: unit.configuration_failed (serial, configurationUuid, errorCode, FAILED)
    end

    opt Kafka event missing, ambiguous, or failed
        MDU->>OWGW: GET /api/v1/device/{serial}/configuration-state?uuid=...
        OWGW->>DB: Read applied, pending, and requested deployment history
        OWGW-->>MDU: 200 OK (appliedUuid, appliedConfiguration, pending state)
    end
```

### 3.2 Current Codebase Defects Addressed by This Spec

Audited in `ra-wlan-cloud-ucentralgw/src/`:

| Component / File | Current Defect / Gap | Spec Fix |
| :--- | :--- | :--- |
| `storage/storage_device.cpp` (`SetPendingDeviceConfiguration`) | Allocates `uuid` from `time(nullptr)` without row lock, monotonic floor, or clock-regression protection. | §4: Atomic DB-transactional allocator with `MAX(...) + 1`. |
| `RESTAPI/RESTAPI_RPC.cpp` (`WaitForCommand`) | Sets `Cmd.Executed = Utils::Now()` before `wait_for`; on timeout `Configure()` sees `Cmd.Executed != 0` and falsely calls `CompleteDeviceConfigurationChange()`. | §6: Leave `Cmd.Executed == 0` while pending; never complete on timeout. |
| `RESTAPI/RESTAPI_device_commandHandler.cpp` (`Configure`) & `CommandManager.cpp` (`CompleteConfigureCommand`) | Only rolls back on `Error == 2`; treats all other non-zero errors (or missing `status`) as `CompleteDeviceConfigurationChange()`. | §6: Strictly require `result.status.error == 0` for `APPLIED`. |
| `CommandManager.cpp` (`onCommandRunnerTimer`) | Calls `SetCommandExecuted()` immediately on socket send; disconnect before reply wipes `OutStandingRequests_` via `ClearQueue()` while `Executed != 0` prevents retry. | §6: Keep command retry-eligible until confirmed, superseded, rejected, or expired. |
| `CommandManager.cpp` (`PostCommand` vs `run` / `ClearQueue`) | `PostCommand` locks `Mutex_`, while `run()`, `onJanitorTimer()`, `ClearQueue()`, and `CommandRunningForDevice()` lock `LocalMutex_` on `OutStandingRequests_`. | §6: Unify under a single mutex protecting `OutStandingRequests_`. |
| `storage/storage_command.cpp` (`AddCommand` / `RemoveOldCommands`) | Deletes prior `completed=0` commands and overwrites single `Devices.pending*` columns, destroying correlation history. | §5, §6: Durable `DeviceConfigHistory` table + explicit `SUPERSEDED` state. |
| `AP_LookForUpgrade.cpp` (`LookForUpgrade`) | Synthesizes `D.UUID = UUID + 2` and rewrites `D.Configuration` when `UUID > D.UUID`; clears `State_.PendingUUID` without DB cleanup on cache hit. | §4, §6: Disable `UUID + 2` mutation for authoritative history; reconcile against stored desired state. |
| `AP_Process_state.cpp` (`Process_state`) | Declares uninitialized `uint64_t UpgradedUUID;` and assigns `State_.UUID = UpgradedUUID;` even when `LookForUpgrade` returns `false`. | §6: Initialize `UpgradedUUID = UUID;` and only update when `LookForUpgrade` succeeds. |
| `RESTAPI/RESTAPI_RPC.cpp` & `GWKafkaEvents.h` | Only emits `unit.configuration_change` synchronously when `ErrorCode == 0` and `Params.has("config")` (skips `compress_cmd`, async retries, and failures). | §8: Emit `unit.configuration_applied` / `unit.configuration_failed` from all result paths including compressed commands. |

---

## 4. Configuration Identity & Atomic `uuid` Allocation

### 4.1 Authoritative Allocation Rules (`MDU-GW-02`, `AC-GW-07`)
1. **Sole Allocator:** OWGW allocates the numeric uCentral `uuid` (`uint64_t`, strictly `> 0`) for every `POST /api/v1/device/{serialNumber}/configure` request, ignoring any wall-clock `UUID` passed in the request body (e.g., from OWPROV `SDK::GW::Device::Configure`).
2. **Atomic Per-Gateway Monotonic Formula:** Within a single database transaction locking the target device row (`SELECT ... FOR UPDATE` on MySQL/PostgreSQL; `BEGIN IMMEDIATE` transaction on SQLite):
   - Read `applied_uuid`, `pending_uuid`, `desired_uuid`, and `last_allocated_uuid` from `Devices` (plus fallback `MAX(configurationUuid)` from `DeviceConfigHistory` for that `SerialNumber`).
   - Let `floor_uuid = max(applied_uuid, pending_uuid, desired_uuid, last_allocated_uuid, existing_device_UUID)`.
   - Let `now_sec = static_cast<uint64_t>(std::time(nullptr))`.
   - Compute:
     ```text
     new_uuid = (now_sec > floor_uuid) ? now_sec : (floor_uuid + 1)
     ```
   - Persist `Devices.last_allocated_uuid = new_uuid`, `Devices.desired_uuid = new_uuid`, `Devices.desired_configuration = canonical_config_json`.
3. **Why this satisfies `AC-GW-07`:**
   - **Same-second / multi-replica concurrency:** Row/transaction serialization ensures Replica A gets `T` and Replica B gets `T + 1` (never duplicate).
   - **NTP / backward clock jump:** Even if `now_sec` jumps backward by hours, `floor_uuid + 1` guarantees strict monotonic increase.
   - **OWGW restart:** `last_allocated_uuid` and `DeviceConfigHistory` live in durable SQL storage, surviving restarts.
4. **Canonical JSON & Hash:**
   - Inject `"uuid": new_uuid` into the JSON config (`Config::SetUUID(new_uuid)`).
   - Compute `configHash` as lowercase hex **SHA-256** of the exact condensed JSON string (`canonical_config_json`) sent to the device.
5. **Optional Caller Correlation:**
   - `POST /api/v1/device/{serialNumber}/configure` accepts an optional string field `correlationId` (max 128 chars). OWGW stores it on `DeviceConfigHistory` and echoes it in Kafka events and REST reconciliation responses.
6. **Legacy Device CRUD & Auto-Upgrade Guards:**
   - `RESTAPI_device_handler::DoPost` and `DoPut`: When setting or updating `Configuration`, allocate `UUID` through the same monotonic floor helper (`> floor_uuid`) instead of raw `Utils::Now()`.
   - `AP_Connection::LookForUpgrade`: When `DeviceConfigHistory` exists for `SerialNumber` (or `desired_uuid > 0`), **never** execute `D.UUID = UUID + 2`.

---

## 5. Data Model & Multi-DB Persistence Schema

### 5.1 `Devices` Table Extensions
Add durable configuration tracking columns to `Devices` (preserving existing `UUID`, `Configuration`, `pendingUUID`, `pendingConfiguration` for backward compatibility):

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `lastAllocatedUUID` | `BIGINT DEFAULT 0` | Highest `configurationUuid` ever allocated for this serial (monotonic watermark). |
| `desiredUUID` | `BIGINT DEFAULT 0` | Latest authoritative `configurationUuid` received from OWPROV (`POST /configure`). |
| `desiredConfiguration` | `TEXT` | Exact canonical JSON for `desiredUUID`. |
| `appliedUUID` | `BIGINT DEFAULT 0` | Highest `configurationUuid` **confirmed applied** (`Error == 0`) by the OLG. |
| `appliedConfiguration` | `TEXT` | Exact canonical JSON corresponding to `appliedUUID`. |
| `appliedConfigHash` | `VARCHAR(64)` | SHA-256 hex digest of `appliedConfiguration`. |
| `appliedAt` | `BIGINT DEFAULT 0` | Unix epoch seconds when `appliedUUID` was confirmed. |

**Migration DDL (`Storage::Create_Devices`, MySQL / PostgreSQL / SQLite):**
```sql
ALTER TABLE Devices ADD COLUMN lastAllocatedUUID BIGINT DEFAULT 0;
ALTER TABLE Devices ADD COLUMN desiredUUID BIGINT DEFAULT 0;
ALTER TABLE Devices ADD COLUMN desiredConfiguration TEXT;
ALTER TABLE Devices ADD COLUMN appliedUUID BIGINT DEFAULT 0;
ALTER TABLE Devices ADD COLUMN appliedConfiguration TEXT;
ALTER TABLE Devices ADD COLUMN appliedConfigHash VARCHAR(64) DEFAULT '';
ALTER TABLE Devices ADD COLUMN appliedAt BIGINT DEFAULT 0;
```
*(Backfill existing rows on startup if `lastAllocatedUUID = 0`: `UPDATE Devices SET lastAllocatedUUID = COALESCE(UUID, 0), appliedUUID = COALESCE(UUID, 0), appliedConfiguration = Configuration, desiredUUID = COALESCE(pendingUUID, UUID, 0)` where `pendingUUID > 0` uses `pendingUUID` for `lastAllocatedUUID`.)*

### 5.2 New `DeviceConfigHistory` Table
Stores every configuration deployment attempt keyed by `(SerialNumber, ConfigurationUUID)` so desired, delivered, failed, superseded, and applied states remain durably correlated across restarts.

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `SerialNumber` | `VARCHAR(30)` | OLG / device serial number. |
| `ConfigurationUUID` | `BIGINT` | Monotonic numeric uCentral `uuid` allocated for this deployment. |
| `CommandUUID` | `VARCHAR(64)` | `CommandList.UUID` of the `configure` command. |
| `CorrelationId` | `VARCHAR(128)` | Optional caller correlation ID from OWPROV/MDU. |
| `ConfigJson` | `TEXT` | Exact canonical JSON (including `"uuid": ConfigurationUUID`). |
| `ConfigHash` | `VARCHAR(64)` | SHA-256 hex digest of `ConfigJson`. |
| `Status` | `VARCHAR(32)` | `QUEUED`, `DELIVERED`, `APPLIED`, `FAILED`, `TIMED_OUT`, `SUPERSEDED`, `REJECTED_STALE`. |
| `SupersededByUUID` | `BIGINT DEFAULT 0` | Non-zero if superseded by a newer `ConfigurationUUID`. |
| `ErrorCode` | `BIGINT DEFAULT 0` | OLG `result.status.error` (or internal code on timeout/stale). |
| `ErrorText` | `TEXT` | OLG `result.status.text` or failure reason. |
| `RetryCount` | `INT DEFAULT 0` | Number of delivery attempts made for this `ConfigurationUUID`. |
| `CreatedAt` | `BIGINT` | Allocation timestamp (epoch seconds). |
| `LastTryAt` | `BIGINT DEFAULT 0` | Timestamp of most recent send attempt. |
| `DeliveredAt` | `BIGINT DEFAULT 0` | Timestamp when frame was sent over WebSocket/Kafka to device. |
| `CompletedAt` | `BIGINT DEFAULT 0` | Terminal state timestamp (`APPLIED`/`FAILED`/`TIMED_OUT`/`SUPERSEDED`/`REJECTED_STALE`). |

**Multi-DB DDL (`Storage::Create_DeviceConfigHistory`):**

* **MySQL:**
  ```sql
  CREATE TABLE IF NOT EXISTS DeviceConfigHistory (
      SerialNumber      VARCHAR(30) NOT NULL,
      ConfigurationUUID BIGINT NOT NULL,
      CommandUUID       VARCHAR(64) NOT NULL,
      CorrelationId     VARCHAR(128) DEFAULT '',
      ConfigJson        LONGTEXT NOT NULL,
      ConfigHash        VARCHAR(64) NOT NULL,
      Status            VARCHAR(32) NOT NULL,
      SupersededByUUID  BIGINT DEFAULT 0,
      ErrorCode         BIGINT DEFAULT 0,
      ErrorText         TEXT,
      RetryCount        INT DEFAULT 0,
      CreatedAt         BIGINT NOT NULL,
      LastTryAt         BIGINT DEFAULT 0,
      DeliveredAt       BIGINT DEFAULT 0,
      CompletedAt       BIGINT DEFAULT 0,
      PRIMARY KEY (SerialNumber, ConfigurationUUID),
      INDEX DCH_CommandUUID (CommandUUID),
      INDEX DCH_Status (SerialNumber, Status)
  );
  ```
* **PostgreSQL & SQLite:**
  ```sql
  CREATE TABLE IF NOT EXISTS DeviceConfigHistory (
      SerialNumber      VARCHAR(30) NOT NULL,
      ConfigurationUUID BIGINT NOT NULL,
      CommandUUID       VARCHAR(64) NOT NULL,
      CorrelationId     VARCHAR(128) DEFAULT '',
      ConfigJson        TEXT NOT NULL,
      ConfigHash        VARCHAR(64) NOT NULL,
      Status            VARCHAR(32) NOT NULL,
      SupersededByUUID  BIGINT DEFAULT 0,
      ErrorCode         BIGINT DEFAULT 0,
      ErrorText         TEXT,
      RetryCount        INT DEFAULT 0,
      CreatedAt         BIGINT NOT NULL,
      LastTryAt         BIGINT DEFAULT 0,
      DeliveredAt       BIGINT DEFAULT 0,
      CompletedAt       BIGINT DEFAULT 0,
      PRIMARY KEY (SerialNumber, ConfigurationUUID)
  );
  CREATE INDEX IF NOT EXISTS DCH_CommandUUID ON DeviceConfigHistory (CommandUUID);
  CREATE INDEX IF NOT EXISTS DCH_Status ON DeviceConfigHistory (SerialNumber, Status);
  ```

### 5.3 Retention & `CommandList` Linkage
* **Retention:** Retain the most recent **50** `DeviceConfigHistory` rows per `SerialNumber`, **never** deleting any row whose `Status` is `QUEUED`, `DELIVERED`, or equals `Devices.appliedUUID` or `Devices.desiredUUID`.
* **`CommandList` Extension:** Add `ConfigurationUUID BIGINT DEFAULT 0` to `CommandList` (via `ALTER TABLE CommandList ADD COLUMN ConfigurationUUID BIGINT DEFAULT 0`) so `CommandManager` always knows which `ConfigurationUUID` a queued `configure` command owns without re-parsing compressed `Details`.
* **`RemoveOldCommands` Guard:** Modify `Storage::RemoveOldCommands` so it only cleans legacy non-`DeviceConfigHistory` rows or updates superseded `CommandList` rows to `Status = 'superseded'` (`completed = Now`) rather than erasing correlation history.

---

## 6. Command Delivery, Retry & Stale-Protection State Machine

### 6.1 Deployment State Diagram

```mermaid
stateDiagram-v2
    [*] --> QUEUED: POST /configure accepted and persisted
    QUEUED --> DELIVERED: Sent over WebSocket/Kafka to connected OLG
    QUEUED --> SUPERSEDED: Newer N+1 accepted before apply
    QUEUED --> TIMED_OUT: command.timeout elapsed while offline/unconfirmed
    DELIVERED --> QUEUED: Disconnect or RPC wait timeout (retry eligible, same uuid)
    DELIVERED --> APPLIED: OLG result.status.error == 0 (and uuid > appliedUUID)
    DELIVERED --> FAILED: OLG result.status.error != 0 (non-stale apply failure)
    DELIVERED --> REJECTED_STALE: OLG reports stale uuid or uuid <= appliedUUID
    DELIVERED --> SUPERSEDED: Newer N+1 accepted (late N reply fenced)
    DELIVERED --> TIMED_OUT: command.timeout elapsed without OLG confirmation
    APPLIED --> [*]
    FAILED --> [*]
    TIMED_OUT --> [*]
    SUPERSEDED --> [*]
    REJECTED_STALE --> [*]
```

### 6.2 Transition Rules & Bug Fixes

| Transition | Trigger | Required DB & Runtime Actions | Kafka Event |
| :--- | :--- | :--- | :--- |
| `[*] -> QUEUED` | `POST /configure` validated | Allocate `uuid = N`; insert `DeviceConfigHistory(QUEUED)` + `CommandList(Executed=0, ConfigurationUUID=N)`; mark prior `QUEUED`/`DELIVERED` rows `< N` as `SUPERSEDED` (`SupersededByUUID=N`); update `Devices.desiredUUID=N`. | None (queued != applied). |
| `QUEUED -> DELIVERED` | Frame sent to OLG (`SendFrame` / `PostCommandDisk` succeeds) | Increment `RetryCount`, set `DeliveredAt/LastTryAt = Now`, keep `CommandList.Executed = 0` so disconnect/timeout remains retryable. | None (delivered != applied). |
| `DELIVERED -> QUEUED` | Device disconnects (`ClearQueue`), RPC wait times out, or `onJanitorTimer` expires in-flight wait | Do **not** call `CompleteDeviceConfigurationChange()`; do **not** mint a new `uuid`; leave `CommandList.Executed = 0` so `CommandManager` retries exact `(N, ConfigJson)`. | None (still retrying). |
| `DELIVERED -> APPLIED` | OLG reply has `result.status.error == 0` AND `N > Devices.appliedUUID` | Mark `DeviceConfigHistory(N)` -> `APPLIED`; update `Devices.appliedUUID = N`, `appliedConfiguration`, `appliedConfigHash`, `appliedAt`, `UUID = N`, `Configuration`, clear `pending*` if `pendingUUID == N`; update `ConfigurationCache`; mark `CommandList` `completed`. | `unit.configuration_applied` + legacy `unit.configuration_change`. |
| `DELIVERED -> FAILED` | OLG reply has `result.status.error != 0` (non-stale) or malformed/missing `status` | Mark `DeviceConfigHistory(N)` -> `FAILED` (`ErrorCode`, `ErrorText`); do **not** update `appliedUUID` or `Devices.UUID`; roll back `pending*` if `pendingUUID == N`; mark `CommandList` `failed`. | `unit.configuration_failed` (`retryable: false` for config/validation errors, `true` if transient). |
| `DELIVERED -> REJECTED_STALE` | `N <= Devices.appliedUUID` on reply, OR OLG returns stale-UUID rejection error | Mark `DeviceConfigHistory(N)` -> `REJECTED_STALE`; do **not** alter `appliedUUID` or `desiredUUID`; mark `CommandList` `failed`. | `unit.configuration_failed` (`retryable: false`). |
| `QUEUED/DELIVERED -> TIMED_OUT` | `(Now - CreatedAt) > command.timeout` without apply confirmation | Mark `DeviceConfigHistory(N)` -> `TIMED_OUT`; mark `CommandList` `timedout`; leave `appliedUUID` unchanged. | `unit.configuration_failed` (`retryable: true`). |
| `QUEUED/DELIVERED -> SUPERSEDED` | Newer `N+1` accepted via `POST /configure` | Mark `N` -> `SUPERSEDED` (`SupersededByUUID = N+1`) and cancel any un-dispatched `CommandList` retry for `N`. | None (`N+1` carries cumulative desired policy). |

### 6.3 Specific Fixes to `RESTAPI_RPC` & `CommandManager`
1. **`RESTAPI_RPC::WaitForCommand` (`src/RESTAPI/RESTAPI_RPC.cpp`):**
   - Do **not** set `Cmd.Executed = Utils::Now()` before `rpc_future.wait_for(...)`. Set `Cmd.Executed` only when a final device RPC response arrives.
   - For `configure`: `Cmd.ErrorCode == 0` is the **only** success condition. When `Cmd.ErrorCode != 0`, always record `COMMAND_FAILED` in `CommandList` and never call `CompleteDeviceConfigurationChange()`.
   - On `wait_for` timeout when `RetryLater == true`: `Cmd.Executed` remains `0`, `Configure()` does **not** promote `pendingConfiguration`, and `CommandManager` retries the exact `Cmd` (`ConfigurationUUID = N`) on the next cycle/reconnect.
2. **`CommandManager` Mutex & Concurrency (`src/CommandManager.cpp`):**
   - Replace split `Mutex_` / `LocalMutex_` usage on `OutStandingRequests_` with a single mutex so `PostCommand`, `run()`, `onJanitorTimer()`, `ClearQueue()`, and `CommandRunningForDevice()` are thread-safe.
   - Never run two `configure` RPCs in parallel on the same `SerialNumber`. If `N` is currently in-flight on the wire when `N+1` arrives, `N+1` stays `QUEUED` in `CommandList` and is dispatched immediately when `N`'s RPC finishes or clears; if `N`'s late reply arrives with `Error == 0`, `N` only updates `appliedUUID` if `N > appliedUUID`, and `N+1` still proceeds to deliver the newer desired config.
3. **`AP_Process_state` & `AP_LookForUpgrade`:**
   - Initialize `uint64_t UpgradedUUID = UUID;` in `AP_Connection::Process_state` before calling `LookForUpgrade`.
   - On device `connect` or `state` reporting running `UUID`:
     - If `UUID == Devices.pendingUUID` and `UUID > Devices.appliedUUID`: confirm `UUID` as `APPLIED` and emit `unit.configuration_applied` (covers cases where the OLG applied right before dropping WebSocket).
     - If `UUID < Devices.desiredUUID` and no `configure` command is already queued/in-flight for `desiredUUID`: enqueue/re-deliver `desiredConfiguration` using the **exact existing `desiredUUID`** (no new `uuid` minted).
     - If `UUID > Devices.desiredUUID` and `DeviceConfigHistory` exists: log a discrepancy warning for reconciliation and do **not** rewrite `D.UUID = UUID + 2`.

---

## 7. OLG ↔ OWGW Protocol Boundary `[OLG Firmware Sign-Off Required]`

OWGW reuses the existing uCentral JSON-RPC 2.0 `configure` method:

* **OWGW → OLG (`configure` request):**
  ```json
  {
    "jsonrpc": "2.0",
    "id": 42,
    "method": "configure",
    "params": {
      "serial": "001122334455",
      "uuid": 1795779001,
      "when": 0,
      "config": { "uuid": 1795779001, "...": "..." }
    }
  }
  ```
  *(Or `compress_64` + `compress_sz` when `Capabilities.compress_cmd == true`.)*

* **OLG → OWGW (`configure` response requirements — requires OLG firmware sign-off):**
  1. **Truthful Apply Confirmation:** OLG must reply `result.status.error == 0` **only after** the configuration (VLANs, bandwidth limits, UTC expiry, interfaces) is validated and committed. Any validation, renderer, or runtime apply failure must return a **non-zero** `result.status.error` and descriptive `result.status.text`, leaving the prior working config active.
  2. **Post-Reboot Stale Rejection:** OLG must persist `lastAppliedUuid` across reboots and reject any incoming `configure` whose `uuid <= lastAppliedUuid` with a non-zero `result.status.error` (e.g., dedicated stale-UUID error code `[TBD with OLG team]`).
  3. **Truthful `connect` / `state` `uuid`:** OLG must report its actual persisted applied `uuid` on `connect` and periodic `state` messages.

---

## 8. Kafka Event Contract (`device_event_queue`)

* **Topic:** `device_event_queue` (`KafkaTopics::DEVICE_EVENT_QUEUE`)
* **Partition Key:** OLG `serialNumber` (lowercase/canonical string matching existing `SerialNumber_`, e.g., `"001122334455"`).
* **Emission Triggers:** Every confirmed OLG result path—synchronous `RESTAPI_RPC::WaitForCommand`, asynchronous `CommandManager::CompleteConfigureCommand`, `connect`/`state` reconciliation (`LookForUpgrade`), and `compress_cmd`-enabled configurations. **Never** emitted on queue, socket send, or timeout before terminal expiry.

### 8.1 `unit.configuration_applied`
```json
{
  "type": "unit.configuration_applied",
  "timestamp": 1795779000,
  "payload": {
    "serialNumber": "001122334455",
    "configurationUuid": 1795779001,
    "commandUuid": "a3f1c2d4-...",
    "correlationId": "occ-101-gen-3",
    "configHash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "status": "SUCCESS"
  }
}
```
*(Omit `correlationId` or set `""` if caller did not supply one.)*

### 8.2 `unit.configuration_failed`
```json
{
  "type": "unit.configuration_failed",
  "timestamp": 1795779060,
  "payload": {
    "serialNumber": "001122334455",
    "configurationUuid": 1795779001,
    "commandUuid": "a3f1c2d4-...",
    "correlationId": "occ-101-gen-3",
    "configHash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "status": "FAILED",
    "errorCode": 2,
    "errorText": "Configuration apply failed on gateway",
    "retryable": false
  }
}
```
* `retryable`: `true` when failure is `TIMED_OUT` or transient delivery failure; `false` when OLG rejected/failed validation (`error != 0`) or `REJECTED_STALE`.

### 8.3 Legacy Compatibility (`unit.configuration_change`)
* Keep `DeviceConfigurationChangeKafkaEvent` (`type: "unit.configuration_change"`) firing **only** when `Error == 0`, fixed so it also extracts the uncompressed canonical `ConfigJson` when `compress_cmd` is enabled and fires from async `CompleteConfigureCommand` as well.

---

## 9. REST API Contracts

### 9.1 `POST /api/v1/device/{serialNumber}/configure` (Updated Response)
Registered on `RESTAPI_ExtRouter` & `RESTAPI_IntRouter`.

* **Request Body:** Existing `{ "serialNumber", "UUID", "when", "configuration" }` plus optional `"correlationId": "<string>"`. (OWGW ignores the input `"UUID"` value for ordering and allocates `configurationUuid` per §4.)
* **Response (`HTTP 200 OK` on queued/pending/applied or non-strict failure, preserving `SDK_gw.cpp` compatibility; `HTTP 400` on invalid config, serial mismatch, or `?strict=true` with `ErrorCode != 0`):**
  ```json
  {
    "UUID": "a3f1c2d4-...",
    "serialNumber": "001122334455",
    "command": "configure",
    "status": "pending",
    "configurationUuid": 1795779001,
    "configHash": "9f86d081...",
    "correlationId": "occ-101-gen-3",
    "submitted": 1795778995,
    "executed": 0,
    "completed": 0,
    "errorCode": 0,
    "errorText": ""
  }
  ```
  * `status` values reflect truth: `"completed"` (only if OLG already confirmed `Error == 0` within the RPC wait window), `"pending"` (queued or awaiting retry/confirmation), or `"failed"` (OLG returned `Error != 0`).

### 9.2 `GET /api/v1/device/{serialNumber}/configuration-state` (New Reconciliation API)
* **Routers:** Must be registered in **both** `RESTAPI_ExtRouter` and `RESTAPI_IntRouter` (`src/RESTAPI/RESTAPI_routers.cpp`).
* **Authorization:** Same OWSEC RBAC / device-access restrictions (`RESTAPI_device_commandHandler` / internal service `X-API-KEY` + `X-INTERNAL-NAME`).
* **Query Parameters:**
  * `uuid` (optional `uint64`): Look up a specific `configurationUuid` deployment record in `DeviceConfigHistory`.
  * `includeConfig` (optional `bool`, default `true`): Include full JSON configuration strings (`applied.configuration`, `pending.configuration`, `requested.configuration`).
* **Response (`200 OK`):**
  ```json
  {
    "serialNumber": "001122334455",
    "connected": true,
    "applied": {
      "configurationUuid": 1795779001,
      "configHash": "9f86d081...",
      "configuration": { "uuid": 1795779001, "...": "..." },
      "appliedAt": 1795779000,
      "commandUuid": "a3f1c2d4-...",
      "correlationId": "occ-101-gen-3"
    },
    "desired": {
      "configurationUuid": 1795779002,
      "configHash": "4b227777...",
      "status": "DELIVERED",
      "commandUuid": "b7e2d1a0-...",
      "correlationId": "occ-102-gen-1",
      "retryCount": 2,
      "lastTryAt": 1795779120,
      "errorCode": 0,
      "errorText": ""
    },
    "requested": {
      "configurationUuid": 1795779001,
      "status": "APPLIED",
      "supersededByUUID": 0,
      "configHash": "9f86d081...",
      "configuration": { "uuid": 1795779001, "...": "..." },
      "errorCode": 0,
      "errorText": "",
      "createdAt": 1795778995,
      "completedAt": 1795779000
    }
  }
  ```
  * Returns `404 Not Found` if `serialNumber` does not exist (or if `?uuid=<N>` is requested and not found in `DeviceConfigHistory`).
  * Allows MDU/OWPROV to inspect `applied.configuration` (and verify apartment VLAN/policy presence, `MDU-GW-05`), check whether a newer deployment is still actively retrying (`desired.status == "QUEUED" | "DELIVERED"`), or see if `N` was `SUPERSEDED` by `N+1`.

---

## 10. Security, Compatibility & Observability

1. **Authorization & Credentials (`MDU-GW-08`):**
   - Enforce existing OWSEC JWT / internal service authentication and device restriction checks on `GET /api/v1/device/{serialNumber}/configuration-state` and `POST /configure`.
   - Never log plaintext secrets, device passwords, or subscriber PPSKs in OWGW logs or Kafka events; log `serialNumber`, `configurationUuid`, `commandUuid`, `configHash`, and `status`.
2. **AP / Switch / Non-MDU Compatibility (`MDU-GW-08`, `AC-GW-06`):**
   - Existing `GET /api/v1/device/{serialNumber}`, `GET /api/v1/commands`, `GET /api/v1/command/{commandUUID}`, `compress_cmd`, and `unit.configuration_change` payloads remain compatible.
   - Only `configure` reliability, monotonic `uuid` allocation, truthful confirmation, and the additive reconciliation endpoint change—AP and switch onboarding/management continue operating without config-schema changes.
3. **Structured Observability:**
   - Emit clear `CONFIG-ALLOC`, `CONFIG-APPLY-OK`, `CONFIG-APPLY-FAIL`, `CONFIG-SUPERSEDE`, and `CONFIG-STALE-REJECT` log entries tagged with `serial`, `configurationUuid`, and `commandUuid`.

---

## 11. Verification & Acceptance Test Matrix

| AC ID | Scenario | Expected Result |
| :--- | :--- | :--- |
| `AC-GW-01` | Send `configure` while OLG is offline, or OLG times out / returns `error = 1` or `2`. | `DeviceConfigHistory` stays `QUEUED` / `FAILED` / `TIMED_OUT`; `Devices.appliedUUID` unchanged; **zero** `unit.configuration_applied` events emitted; `POST /configure` never claims `"completed"`. |
| `AC-GW-02` | OLG applies `configure` (`error == 0`) for both uncompressed and `compress_cmd` devices, both sync and via async retry. | `unit.configuration_applied` published on `device_event_queue` with `serialNumber`, original `configurationUuid`, `configHash`, `status: "SUCCESS"`; failure emits `unit.configuration_failed`. |
| `AC-GW-03` | Drop/ignore Kafka message; call `GET /api/v1/device/{serial}/configuration-state` (with and without `?uuid=`). | Returns exact `applied.configurationUuid`, full `applied.configuration`, `configHash`, and status of requested `uuid`. |
| `AC-GW-04` | OLG disconnects mid-RPC, reconnects later, and finishes apply (or expires after `command.timeout`). | `CommandManager` retries exact original `(configurationUuid, configJson)`; no duplicate deployment; no false completion on disconnect/timeout. |
| `AC-GW-05` | Push `N` (Apt 101), then `N+1` (Apt 101 + Apt 102) concurrently; `N+1` applies. | `N` marked `SUPERSEDED` (`SupersededByUUID = N+1`); `N+1` confirmed `APPLIED`; REST reconciliation returns `N+1` config containing both policies. |
| `AC-GW-06` | Run existing AP and switch `configure`, `connect`, `state`, and `upgrade` flows. | All existing AP/switch behaviors and legacy `unit.configuration_change` work without regressions. |
| `AC-GW-07` | Fire 20 concurrent `POST /configure` calls across 2+ OWGW replicas, step system clock backward by 600s, and restart OWGW. | Allocated `configurationUuid`s are strictly increasing with zero duplicates/regressions; `desired`/`applied` state survives restart. |
| `AC-GW-08` | Retry `N` after disconnect; also deliver stale `N` after `N+1` applied and after OLG reboot. | Retry preserves original `uuid` and content; OWGW fences stale `N` and OLG rejects `N <= applied_uuid` without overwriting `N+1`. |

---

## 12. External Sign-Off Checklist

The following items require confirmation from sibling teams before closing review of this specification:

- [ ] **OLG Firmware Team (`D-01`):** Confirm uCentral `configure` returns `result.status.error == 0` strictly upon committed apply and non-zero on any validation/renderer/apply failure.
- [ ] **OLG Firmware Team (`D-02`):** Confirm OLG persists `lastAppliedUuid` across reboots, rejects `uuid <= lastAppliedUuid`, and specify the exact stale-rejection error code/text.
- [ ] **OWPROV Team (`D-03`, `D-04`, `D-11`):** Confirm `SDK::GW::Device::Configure` (`ra-wlan-cloud-owprov/src/sdks/SDK_gw.cpp`) adopts OWGW-returned `configurationUuid` and truthful `status` (and passes `correlationId` if needed).
- [ ] **MDU Team (`D-07`, `D-09`, `D-10`):** Confirm `unit.configuration_applied` / `unit.configuration_failed` Kafka schemas and `GET /api/v1/device/{serialNumber}/configuration-state` response structure satisfy Spec 4 §9.1 reconciliation.
