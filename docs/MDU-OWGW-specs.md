# Mango Cloud MDU — OWGW Technical Specification

**Version:** 0.2  |  **Status:** Draft for engineering review  
**Target repository:** `routerarchitects/ra-wlan-cloud-ucentralgw`  
**Requirements baseline:** [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md) (v0.1)  
**Design baseline:** Mango Cloud MDU – Subscriber Lifecycle and Network Activation Design Specification v0.2 (27 November 2026)  
**Cross-service PR references:** See **Section 1.4**

---

## 1. Purpose, Motive & Scope

### 1.1 Motive: Clean MDU Integration Without Disrupting OWGW
The goal of this specification is to integrate **Mango Cloud MDU** cleanly and reliably into OWGW (`ra-wlan-cloud-ucentralgw`) **with minimal, non-invasive changes**. Rather than re-architecting OWGW's core configuration pipeline, DB schema, or legacy AP/switch/gateway mechanics, this specification scopes OWGW changes strictly to the **two integration capabilities MDU requires immediately**:

1. **Read-Only REST Reconciliation API (`GET /api/v1/device/{serialNumber}/configuration-state`)** — so MDU/OWPROV can resolve the gateway's active configuration, pending configuration, and latest `configure` command status on demand whenever a Kafka notification is missing, ambiguous, or failed (`MDU-GW-05`, `AC-GW-03`).
2. **Explicit Kafka Outcome Events (`unit.configuration_applied` & `unit.configuration_failed`)** — published on `device_event_queue` across all `configure` completion and failure/timeout paths, including asynchronous retries and `compress_cmd`-enabled devices (`MDU-GW-04`, `AC-GW-02`).

All other OWGW legacy behaviors—DB schemas (`Devices`, `CommandList`), `uuid` allocation (`time(nullptr)`), `CommandManager` scheduling/retry mechanics, `AP_LookForUpgrade`, and `POST /configure` contracts—**stay as-is** and are strictly deferred to follow-up issues (**Section 7**).

### 1.2 Adopted Decisions for This Scope

| # | Decision Area | Adopted Baseline | Why Proposed |
| :--- | :--- | :--- | :--- |
| **D-01** | Zero DB schema changes | Read reconciliation state from existing `Devices` + `CommandList` tables; read `configurationUuid` from existing `Cmd.Details` JSON. | Avoids database migrations, backfill risk, and multi-replica schema coordination during MDU integration. |
| **D-02** | Read-only REST reconciliation (`P0 #5`) | Expose `GET /api/v1/device/{serialNumber}/configuration-state` via `RESTAPI_device_commandHandler::DoGet()` (`RESTAPI_ExtRouter` + `RESTAPI_IntRouter`). | Idiomatic to OWGW (inherits existing routing, MAC validation, and OWSEC/internal auth) while leaving `GET /api/v1/device/{serialNumber}` untouched (`AC-GW-06`). |
| **D-03** | Explicit Kafka outcome events (`P0 #3`) | Emit `unit.configuration_applied` (`ErrorCode == 0`) and `unit.configuration_failed` (`ErrorCode != 0` or timeout/expiry) on `device_event_queue` keyed by `serialNumber`. | Required by MDU Spec v0.2 §9.1 (`MDU-GW-04`); fixes existing `compress_cmd`, async retry, and failure-event blind spots. |
| **D-04** | Compact Kafka payloads | Emit compact `{ serialNumber, configurationUuid, commandUuid, status, ... }` payloads without full config JSON. | Prevents hitting `KafkaManagerMaximumPayloadSize()` limits and avoids leaking Wi-Fi/PPSK/device credentials into Kafka (`MDU-GW-08`). |
| **D-05** | Legacy `unit.configuration_change` | Keep emitting `unit.configuration_change` on `ErrorCode == 0` (also fixing `compress_cmd` + async paths) alongside the new events. | Preserves full backward compatibility with any existing consumers (`MDU-GW-08`, `AC-GW-06`). |

### 1.3 Requirements Traceability

| ID | Status in This Spec | How Handled |
| :--- | :--- | :--- |
| `MDU-GW-01` | Preserved (unchanged) | Reuses existing `POST /api/v1/device/{serialNumber}/configure`, queue, timeout, and retry path. |
| `MDU-GW-04`, `AC-GW-02` | **In Scope (§5)** | Explicit `unit.configuration_applied` & `unit.configuration_failed` on `device_event_queue` across sync, async, timeout, and `compress_cmd` paths. |
| `MDU-GW-05`, `AC-GW-03` | **In Scope (§4)** | Read-only `GET /api/v1/device/{serialNumber}/configuration-state` returning applied/pending config + `uuid` + latest `configure` command state. |
| `MDU-GW-08`, `AC-GW-06` | **In Scope (§4, §5, §6)** | Uses existing OWSEC/internal auth, keeps secrets out of Kafka, and preserves AP/switch/legacy REST & Kafka compatibility. |
| `MDU-GW-02`, `MDU-GW-03`, `MDU-GW-06`, `MDU-GW-07`, `AC-GW-01`, `AC-GW-04`, `AC-GW-05`, `AC-GW-07`, `AC-GW-08` | **Deferred (§7)** | Legacy OWGW improvements (atomic DB `uuid` allocator, `WaitForCommand`/`Error != 2` promotion fixes, `CommandManager` retry-on-disconnect, `DeviceConfigHistory`, and `LookForUpgrade` changes) are deferred to follow-up issues. |

### 1.4 Cross-Service Reference PRs (MDU End-to-End Flow)

Reviewers (human and AI) should cross-reference the following sibling PRs that define the end-to-end Mango Cloud MDU architecture and confirm how OWGW fits into the flow:

| Service / Repo | PR Reference | Status | Role in MDU Flow & Relevance to OWGW |
| :--- | :--- | :--- | :--- |
| **MDU Service** (`mango-mdu-service`) | [`routerarchitects/mango-mdu-service#40`](https://github.com/routerarchitects/mango-mdu-service/pull/40) | Merged | Adds `docs/MDU-Service-Requirements.md` (`MDU-MDU-01`–`24`). **Primary consumer of OWGW's `device_event_queue` events** (`MDU-MDU-21`, `MDU-MDU-22`); gates `PROVISIONING_RADIUS` behind confirmed gateway policy application (`MDU-MDU-19`), reconciles missing/superseding `uuid`s via OWGW REST reconciliation, and runs exponential backoff retries (`15/30/60/120/240s`, max `300s`). |
| **OWPROV** (`ra-wlan-cloud-owprov`) | [`routerarchitects/ra-wlan-cloud-owprov#144`](https://github.com/routerarchitects/ra-wlan-cloud-owprov/pull/144) | Merged | Adds `docs/MDU-OWPROV-Requirements.md` (`MDU-PROV-01`–`18`). Owns apartment VLAN/OLG topology, desired gateway policy, and atomic multi-apartment config merge; deploys complete uCentral configurations to OWGW (`MDU-PROV-09`, `MDU-PROV-15`). |
| **OWSEC** (`ra-wlan-cloud-ucentralsec`) | [`routerarchitects/ra-wlan-cloud-ucentralsec#36`](https://github.com/routerarchitects/ra-wlan-cloud-ucentralsec/pull/36) | Merged | Adds `docs/design/MDU-OWSEC-Requirements.md`. Owns subscriber identity creation, email verification, token validation, and signup lifecycle events (upstream of gateway provisioning). |
| **OWSUB / User Portal** (`ra-wlan-cloud-userportal`) | [`routerarchitects/ra-wlan-cloud-userportal#91`](https://github.com/routerarchitects/ra-wlan-cloud-userportal/pull/91) | Merged | Adds `docs/MDU-OWSUB-Requirements.md`. Owns subscriber-facing portal APIs, onboarding context lookup, and decoupled commercial entitlement vs. provisioning status display (`MDU-MDU-10`). |
| **RADIUSDesk** (`rdcore`) | [`routerarchitects/rdcore#6`](https://github.com/routerarchitects/rdcore/pull/6) | Merged | Adds `docs/MDU-RADIUS-Requirements.md`, `docs/MDU-UI-Requirements.md`, and PPSK/FreeRADIUS Docker changes. Called directly by MDU via authenticated REST (`POST /api/v1/ppsk/ensure-active`, `GET /api/v1/ppsk/operations/{operationId}`) **only after** OWGW confirms gateway policy application (`Kafka is not required` for RADIUSDesk). |
| **Billing Service** (`mango-billing-service`) | [`routerarchitects/mango-billing-service#75`](https://github.com/routerarchitects/mango-billing-service/pull/75) | External / Private *(404 unauthenticated)* | Referenced for subscription purchase and `BILLING_ENTITLEMENT_CHANGED` (`billing_lifecycle` topic, `accessValidUntil`); PR diff was inaccessible without repository credentials during spec authoring. |
| **OWGW Upstream Draft** (`wlan-cloud-ucentralgw`) | [`Telecominfraproject/wlan-cloud-ucentralgw#444`](https://github.com/Telecominfraproject/wlan-cloud-ucentralgw/pull/444) | Closed (unmerged upstream) | Early upstream draft of `docs/MDU-OWGW-Requirements.md`; superseded locally by [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md) in `routerarchitects/ra-wlan-cloud-ucentralgw`. |

---

## 2. Assumptions and Prerequisites

To help reviewers separate **verified codebase capabilities** from **assumptions that still require validation or cross-team sign-off**, this design depends on the following baseline facts and prerequisites.

### 2.1 Confirmed System Capabilities (Verified in Repository)
- **Existing Persistence:** `Devices` stores `UUID`, `Configuration`, `LastConfigurationChange`, `pendingUUID`, `pendingConfiguration`, and `pendingConfigurationCmd` (`src/storage/storage_tables.cpp`). `CommandList` stores `UUID`, `SerialNumber`, `Command`, `Status`, `Details`, `Results`, `ErrorCode`, `ErrorText`, `Submitted`, `Executed`, `Completed`, and `LastTry`.
- **`configurationUuid` Availability Without Schema Changes:** In `RESTAPI_device_commandHandler::Configure` (`src/RESTAPI/RESTAPI_device_commandHandler.cpp:940-947`), `Cmd.Details` is populated with the **uncompressed** `Params` JSON (`{ "serial", "uuid": NewUUID, "when", "config" }`) *before* `compress_cmd` compresses `ConfigParams`. Thus `Cmd.Details` always retains `configurationUuid` (`"uuid"`) and `"config"` across sync, async, and compressed paths.
- **Kafka Producer:** OWGW already publishes serial-keyed events to `device_event_queue` via `GWKafkaEvents::Send()` (`src/GWKafkaEvents.cpp`).
- **Dual REST Routers & Auth:** `RESTAPI_device_commandHandler` (`/api/v1/device/{serialNumber}/{command}`) is already registered on both `RESTAPI_ExtRouter` and `RESTAPI_IntRouter` (`src/RESTAPI/RESTAPI_routers.cpp`) with OWSEC JWT / internal service auth and `DeviceRestrictions`.

### 2.2 Assumptions & Prerequisites Requiring Validation

| ID | Assumption / Prerequisite | Impact if Violated | Validation / Owner |
| :--- | :--- | :--- | :--- |
| **A-01** | **OLG firmware returns `result.status.error == 0` strictly upon committed apply and rejects stale `uuid <= lastAppliedUuid` after reboot.** | Unverified locally (OLG firmware repo is outside this workspace). False `error == 0` or post-reboot overwrite would corrupt MDU state. | Requires OLG firmware verification & sign-off (§9). |
| **A-02** | **Kafka consumers on `device_event_queue` tolerate additive event types (`unit.configuration_applied`, `unit.configuration_failed`) alongside `unit.configuration_change`.** | Strict legacy consumers could fail deserialization on unknown `type` values; MDU must handle at-least-once delivery. | Requires confirmation from MDU & existing consumer owners (§9). |
| **A-03** | **MDU reconciles within `CommandList` command retention and accepts deferred legacy OWGW risks (§7).** | Until follow-up issues are completed, `time(nullptr)` UUID collisions, timeout/`Error != 2` `Devices` promotion, and `RemoveOldCommands` pruning remain unchanged. | Confirmed as intentional scope boundary for clean initial MDU integration. |

---

## 3. End-to-End Integration Flow

```mermaid
sequenceDiagram
    participant MDU
    participant OWPROV
    participant OWGW
    participant DB as OWGW DB (Devices + CommandList)
    participant OLG
    participant Kafka as Kafka device_event_queue

    MDU->>OWPROV: Activate/update apartment policy
    OWPROV->>OWGW: POST /api/v1/device/{serial}/configure (existing)
    OWGW->>DB: Existing SetPendingDeviceConfiguration + CommandList
    OWGW->>OLG: Existing JSON-RPC configure (uncompressed Cmd.Details saved)
    OLG-->>OWGW: JSON-RPC result (status.error, text)

    Note over OWGW,Kafka: Point 2 (§5): Explicit Kafka Outcome Events
    alt Sync or Async result.status.error == 0
        OWGW->>Kafka: unit.configuration_applied (serial, configurationUuid, commandUuid, SUCCESS)
        OWGW->>Kafka: unit.configuration_change (legacy event, fixed for async + compress_cmd)
    else Sync or Async result.status.error != 0 or Timeout/Expired
        OWGW->>Kafka: unit.configuration_failed (serial, configurationUuid, commandUuid, errorCode, FAILED)
    end

    Note over MDU,OWGW: Point 1 (§4): Read-Only REST Reconciliation
    opt Kafka event missing, ambiguous, or failed
        MDU->>OWGW: GET /api/v1/device/{serial}/configuration-state
        OWGW->>DB: Read Devices + newest CommandList configure row(s)
        OWGW-->>MDU: 200 OK (connected, configurationUuid, configuration, pending, latestConfigureCommand)
        MDU->>MDU: Inspect configuration JSON for apartment policy; avoid duplicate retry if pending
    end
```

---

## 4. Detailed Design — Point 1: REST Reconciliation API

### 4.1 Why This Solution Is Proposed
1. **Kafka events can be missed or delayed (`MDU-GW-05`, `AC-GW-03`):** If MDU restarts, experiences consumer lag, or sees a failure/timeout, MDU needs an on-demand REST lookup instead of continuous polling (MDU Spec v0.2 §9.1).
2. **Numeric `uuid` comparison alone cannot prove apartment policy (`MDU-GW-05`):** In MDU, one OLG serves an entire building. If Apt 102 (`uuid = 1002`) supersedes Apt 101 (`uuid = 1001`), seeing `1002 > 1001` does not prove Apt 101's VLAN/bandwidth/expiry rules are inside `1002`. MDU must inspect the **actual configuration JSON** returned by OWGW.
3. **Avoid duplicate deployments (`MDU-GW-07`):** Returning `pendingConfigurationUuid` alongside `latestConfigureCommand` (`status`, `lastTry`, `errorCode`) lets MDU see if OWGW already has an active retry in flight before scheduling another push.
4. **Why a dedicated read-only subcommand (`configuration-state`) instead of modifying `GET /api/v1/device/{serialNumber}` or adding new DB tables:**
   - Leaves `GET /api/v1/device/{serialNumber}` and `GET /api/v1/commands` 100% unchanged for existing UI/OWPROV callers (`AC-GW-06`).
   - Combines `Devices` + live `Connected()` + `CommandList` latest `configure` command (with extracted `configurationUuid`) in **one** call without requiring any SQL migrations.

### 4.2 End-to-End Implementation Plan

#### A. Routing & Handler Registration
* **Constants (`src/framework/ow_constants.h` & `APCommands`):**
  * Add `APCommands::Commands::configuration_state` mapped to string `"configuration-state"` in `APCommands::to_apcommand` / `to_string`.
* **Handler (`src/RESTAPI/RESTAPI_device_commandHandler.h` & `.cpp`):**
  * Add `void GetConfigurationState();` declaration in `RESTAPI_device_commandHandler`.
  * In `RESTAPI_device_commandHandler::DoGet()` (`L74-127`), add `case APCommands::Commands::configuration_state: return GetConfigurationState();`.
  * Because `RESTAPI_device_commandHandler` (`/api/v1/device/{serialNumber}/{command}`) is already registered in **both** `RESTAPI_ExtRouter` and `RESTAPI_IntRouter` (`src/RESTAPI/RESTAPI_routers.cpp`), the endpoint is automatically available for external OWSEC JWT callers and internal microservice callers (`X-API-KEY` + `X-INTERNAL-NAME`), and automatically enforces MAC normalization and device existence (`404 Not Found`).

#### B. Internal Execution Logic (`GetConfigurationState()`)
The handler is **strictly read-only** (zero DB writes, zero `uuid` allocation, zero device commands):

1. **Parse query parameters:**
   * `includeConfig` (bool, default `true`): Whether to include full JSON objects/strings for `configuration` and `pendingConfiguration`.
   * `uuid` (optional `uint64`, default `0`): Optional `configurationUuid` filter to check status of a specific deployment attempt against current `Devices` and recent `CommandList` rows.
2. **Load device state (`Devices`):**
   * Call `StorageService()->GetDevice(SerialNumber_, TheDevice)` (already loaded in `DoGet()`, can be reused or passed in).
   * Extract:
     * `Device.UUID` (`configurationUuid`)
     * `Device.Configuration` (parsed JSON or raw string)
     * `Device.LastConfigurationChange`
     * `Device.pendingUUID` (`pendingConfigurationUuid`)
     * `Device.pendingConfiguration`
3. **Check live device connectivity:**
   * Call `GetAPServer()->Connected(SerialNumberInt_)` to populate `"connected": true|false`.
4. **Load latest `configure` command (`CommandList`):**
   * Call `StorageService()->GetNewestCommands(SerialNumber_, 20, RecentCommands)` (`src/storage/storage_command.cpp:527-553`).
   * Filter in order (`Submitted DESC`) for entries where `Cmd.Command == uCentralProtocol::CONFIGURE`:
     * Pick the newest entry as `latestConfigureCommand`.
     * Extract `configurationUuid` from `Cmd.Details` by parsing `Cmd.Details` JSON (`obj->get("uuid")`, falling back to `0` if unparseable).
     * If `?uuid=<N>` was supplied, also match `N` against `Device.UUID`, `Device.pendingUUID`, and the scanned `configure` rows from `RecentCommands` to populate `requested` (returning `requested: null` or `404` if not found—see §4.3).
5. **Serialize JSON response (`200 OK`):** Return the unified JSON payload via `ReturnObject(...)`.

### 4.3 REST API Contract
* **Endpoint:** `GET /api/v1/device/{serialNumber}/configuration-state`
* **Query Parameters:**
  * `includeConfig` (`true` | `false`, default `true`)
  * `uuid` (optional `uint64`)
* **Response (`200 OK`):**
  ```json
  {
    "serialNumber": "001122334455",
    "connected": true,
    "configurationUuid": 1795779001,
    "configuration": { "uuid": 1795779001, "...": "..." },
    "lastConfigurationChange": 1795779000,
    "pendingConfigurationUuid": 1795779002,
    "pendingConfiguration": { "uuid": 1795779002, "...": "..." },
    "latestConfigureCommand": {
      "commandUuid": "b7e2d1a0-...",
      "configurationUuid": 1795779002,
      "status": "pending",
      "submitted": 1795779050,
      "executed": 0,
      "completed": 0,
      "lastTry": 1795779110,
      "errorCode": 0,
      "errorText": ""
    }
  }
  ```
  * When `includeConfig=false`: `configuration` and `pendingConfiguration` are omitted.
  * When `?uuid=<N>` is passed, include `"requested"`:
    ```json
    "requested": {
      "configurationUuid": 1795779001,
      "state": "applied",
      "commandUuid": "a3f1c2d4-...",
      "errorCode": 0,
      "errorText": ""
    }
    ```
    where `state` is derived read-only as:
    * `"applied"` if `N == Device.UUID` (and not superseded by an explicit failed command for `N`),
    * `"pending"` if `N == Device.pendingUUID` or a matching `CommandList` row has `Status == "pending"`,
    * `"failed"` / `"timedout"` if the matching `CommandList` row failed/timed out,
    * `"superseded"` if `Device.UUID > N` (newer configuration is already on the device),
    * `"unknown"` if `N` is not found in `Devices` or recent `CommandList` rows.
* **Error Responses:** `400 Bad Request` (invalid serial/parameters), `401`/`403` (unauthorized), `404 Not Found` (device `serialNumber` does not exist).

### 4.4 How MDU / OWPROV Consumes Reconciliation
1. **Trigger:** MDU calls `GET .../configuration-state` **only on demand** (when an expected Kafka event is missing after a grace window, or after `unit.configuration_failed` / HTTP timeout)—never as continuous polling.
2. **Policy check:** If `configurationUuid >= expectedUuid`, MDU inspects `configuration` JSON to confirm the apartment's VLAN, bandwidth caps, and `validUntil` UTC expiry are present → if yes, marks activation **`READY`**.
3. **Retry coordination:** If not yet in `configuration`, MDU checks `latestConfigureCommand.status == "pending"` (or `pendingConfigurationUuid > 0`) and avoids issuing a duplicate deployment while OWGW is still retrying.

---

## 5. Detailed Design — Point 2: Explicit Kafka Outcome Events (`device_event_queue`)

### 5.1 Why This Solution Is Proposed
Auditing `ra-wlan-cloud-ucentralgw/src/` proved **four concrete gaps** in OWGW's current Kafka behavior:
1. **No MDU outcome contract (`MDU-GW-04`):** `DeviceConfigurationChangeKafkaEvent` (`src/GWKafkaEvents.h:50-74`) emits `type = "unit.configuration_change"` with no `configurationUuid`, no `commandUuid`, and no `status` (`SUCCESS` | `FAILED`). MDU Spec v0.2 (§9.1) expects `unit.configuration_applied` and `unit.configuration_failed` on `device_event_queue`.
2. **`compress_cmd` blind spot (`RESTAPI_RPC.cpp:205`):** In `RESTAPI_device_commandHandler::Configure` (`L957-968`), when device capabilities include `"compress_cmd": true`, `ConfigParams` is replaced with `{ "compress_64", "compress_sz" }`. `WaitForCommand` then checks `Params.has("config")`—which evaluates to **`false`**, emitting **zero** Kafka events even on success.
3. **Async/retried completion blind spot (`CommandManager.cpp:122-157`):** When a `configure` command is queued (device offline/deferred/timed out) and later completes via `CommandManager::CompleteConfigureCommand`, **no Kafka event is ever emitted**.
4. **Failure & timeout blind spot:** Neither `WaitForCommand` (`RESTAPI_RPC.cpp:191-213`), `CompleteConfigureCommand`, `onJanitorTimer` (`SetCommandTimedOut`), nor `RemoveTimedOutCommands` emits any Kafka failure event when a `configure` command fails or expires.

### 5.2 End-to-End Implementation Plan

#### A. New Event Classes (`src/GWKafkaEvents.h`)
Add two subclasses of `GWKafkaEvents` (which posts `{ "type", "timestamp", "payload" }` to `KafkaTopics::DEVICE_EVENT_QUEUE` keyed by `Utils::IntToSerialNumber(serialNumber_)` via `GWKafkaEvents::Send()`):

1. **`DeviceConfigurationAppliedKafkaEvent` (`type = "unit.configuration_applied"`):**
   * Fields set on `payload_`:
     * `serialNumber` (`std::string`)
     * `configurationUuid` (`uint64_t`)
     * `commandUuid` (`std::string`)
     * `status` (`"SUCCESS"`)
2. **`DeviceConfigurationFailedKafkaEvent` (`type = "unit.configuration_failed"`):**
   * Fields set on `payload_`:
     * `serialNumber` (`std::string`)
     * `configurationUuid` (`uint64_t`)
     * `commandUuid` (`std::string`)
     * `status` (`"FAILED"`)
     * `errorCode` (`int64_t` / `uint64_t`)
     * `errorText` (`std::string`)
3. **Helper Function for Extracting `configurationUuid` and `config` from `Cmd.Details`:**
   * Create a shared helper (e.g., `ExtractConfigureMetadata(const std::string &DetailsJson, uint64_t &ConfigUuid, Poco::JSON::Object::Ptr &ConfigObj)`):
     * Parses `Cmd.Details` (which `Configure()` at `L945-947` always populates uncompressed before `compress_cmd` runs).
     * Reads `uuid` (`uint64_t`) and `config` (`Poco::JSON::Object::Ptr`).
     * This ensures **both `compress_cmd = true` and `compress_cmd = false`** always produce identical `configurationUuid` and legacy `unit.configuration_change` payloads without decompressing `compress_64`.

#### B. All Emission Paths Wired in OWGW

| Path | Location | Condition | Events Emitted |
| :--- | :--- | :--- | :--- |
| **1. Sync RPC reply** | `RESTAPI_RPC::WaitForCommand` (`src/RESTAPI/RESTAPI_RPC.cpp`) | `Cmd.Command == "configure"` AND final RPC reply arrived (`rpc_result == ready`) | **If `Cmd.ErrorCode == 0` and valid `result.status`:** emit `unit.configuration_applied` + legacy `unit.configuration_change` (extracting `config` from `Cmd.Details` if `Params` was compressed).<br>**If `Cmd.ErrorCode != 0` or missing `result`/`status`:** emit `unit.configuration_failed` (`errorCode`, `errorText`). |
| **2. Sync RPC timeout / offline queue** | `RESTAPI_RPC::WaitForCommand` (`L71-77`, `L93-98`, `L231-235`) | Command transitions to `COMMAND_PENDING` | **None** (command is queued/pending, not applied or terminally failed). |
| **3. Async / Retry RPC reply** | `CommandManager::CompleteConfigureCommand` (`src/CommandManager.cpp:122-157`) | Gateway replies to queued/retried `configure` (`rpc_entry == nullptr`) | Load `CmdDetails` via `StorageService()->GetCommand(Command.UUID, CmdDetails)` to extract `configurationUuid` and `config` from `CmdDetails.Details` (fallback to `Devices.pendingUUID` if needed).<br>**If `Payload` has `result.status` and `Error == 0`:** emit `unit.configuration_applied` + legacy `unit.configuration_change`.<br>**Otherwise (`Error != 0` or invalid/missing `result.status`):** emit `unit.configuration_failed` (`errorCode`, `errorText`). |
| **4. Async In-Flight Timeout** | `CommandManager::onJanitorTimer` (`src/CommandManager.cpp:259-270`) | `request->second.Command == configure` and `delta > 10min` (`SetCommandTimedOut`) | Look up `Cmd` via `GetCommand(request->second.UUID, ...)`, extract `configurationUuid`, and emit `unit.configuration_failed` (`errorCode: -1`, `errorText: "Command timed out waiting for device response"`). |
| **5. Queued Command Expiry** | `Storage::RemoveTimedOutCommands` (`src/storage/storage_command.cpp:444-460`) / `CommandManager::onCommandRunnerTimer` (`L325-330`) | `configure` row exceeds `command.timeout` (`Status='timedout'`) | Before/when marking `timedout` (at `onCommandRunnerTimer` `L329` and for rows selected by `RemoveTimedOutCommands`), emit `unit.configuration_failed` (`errorCode: -1`, `errorText: "Command expired before delivery"`). |

### 5.3 Kafka Event Schemas (`device_event_queue`)
* **Topic:** `device_event_queue` (`KafkaTopics::DEVICE_EVENT_QUEUE`)
* **Partition Key:** `serialNumber` (ensuring per-gateway ordering within the Kafka partition).

```json
{
  "type": "unit.configuration_applied",
  "timestamp": 1795779000,
  "payload": {
    "serialNumber": "001122334455",
    "configurationUuid": 1795779001,
    "commandUuid": "a3f1c2d4-...",
    "status": "SUCCESS"
  }
}
```

```json
{
  "type": "unit.configuration_failed",
  "timestamp": 1795779060,
  "payload": {
    "serialNumber": "001122334455",
    "configurationUuid": 1795779001,
    "commandUuid": "a3f1c2d4-...",
    "status": "FAILED",
    "errorCode": 2,
    "errorText": "Configuration apply failed on gateway"
  }
}
```

### 5.4 How MDU Uses These Events
1. **MDU** consumes `device_event_queue` in its own dedicated consumer group (Design Spec v0.2 §9.1).
2. On `unit.configuration_applied`: MDU matches `serialNumber` + `configurationUuid` to its pending `network_activation_workflows` record, triggers REST reconciliation (§4) if `configurationUuid` differs/supersedes or needs policy verification, and commits subscriber `READY` state before acknowledging the Kafka offset.
3. On `unit.configuration_failed`: MDU records the error on the workflow and schedules its exponential backoff retry (`15, 30, 60, 120, 240s`, capped at `300s`) or operator alert, checking REST reconciliation (§4) if needed.

---

## 6. Security, Compatibility & Verification

### 6.1 Compatibility & Security Guardrails (`MDU-GW-08`, `AC-GW-06`)
* **Auth:** `GET /api/v1/device/{serialNumber}/configuration-state` uses existing OWSEC / internal service auth and `DeviceRestrictions` inside `RESTAPI_device_commandHandler`.
* **Secret Redaction:** Full device configurations (Wi-Fi passphrases, SSH, RADIUS secrets) are never placed inside `unit.configuration_applied` / `unit.configuration_failed` payloads or info logs.
* **Zero Regressions:** AP, switch, and existing gateway `POST /configure`, `GET /device/{serial}`, `GET /commands`, and `unit.configuration_change` behaviors remain backward-compatible.

### 6.2 Verification Test Matrix (In-Scope)

| Test ID | Scenario | Expected Result |
| :--- | :--- | :--- |
| **T-01** | Sync `POST /configure` succeeds (`ErrorCode == 0`), both with `compress_cmd=false` and `compress_cmd=true`. | `unit.configuration_applied` emitted on `device_event_queue` with `serialNumber`, `configurationUuid`, `commandUuid`, `status: "SUCCESS"`; `unit.configuration_change` also emitted. |
| **T-02** | `POST /configure` fails (`ErrorCode != 0` or missing `result.status`) synchronously or via async `CompleteConfigureCommand`. | `unit.configuration_failed` emitted with `serialNumber`, `configurationUuid`, `commandUuid`, `status: "FAILED"`, `errorCode`, `errorText`; `unit.configuration_applied` is **not** emitted. |
| **T-03** | Device offline during `POST /configure` (`COMMAND_PENDING`), then reconnects and applies via `CommandManager::CompleteConfigureCommand`. | No event emitted while pending; `unit.configuration_applied` emitted upon `Error == 0` reply. |
| **T-04** | Command expires/times out (`onJanitorTimer` or `RemoveTimedOutCommands`). | `unit.configuration_failed` emitted with timeout error details. |
| **T-05** | Call `GET /api/v1/device/{serial}/configuration-state` (external JWT + internal service auth, `includeConfig=true/false`, `?uuid=N`). | Returns `200 OK` with `Devices` config/`UUID`/`pendingUUID` + `latestConfigureCommand` + `requested` state; `404` on unknown serial; `401/403` on unauthorized caller. |
| **T-06** | Existing AP/switch `configure`, `GET /api/v1/device/{serial}`, `GET /api/v1/commands` tests. | All pass with zero regressions and zero DB schema changes. |

---

## 7. Strictly Deferred Improvements (Follow-Up Issues)

To keep OWGW stable and avoid invasive changes during initial MDU integration, all legacy OWGW improvements and broader architectural enhancements identified during the codebase audit are **explicitly out of scope** here and deferred to dedicated follow-up issues:

| Follow-Up Issue | Legacy OWGW Item Deferred | Current Behavior Retained Now | Why Deferred |
| :--- | :--- | :--- | :--- |
| **FU-01: Atomic Per-Gateway `uuid` Allocator (`MDU-GW-02`, `AC-GW-07`)** | Replace `time(nullptr)` in `SetPendingDeviceConfiguration` (`storage_device.cpp`) and `Utils::Now()` in `RESTAPI_device_handler` with row-locked monotonic `MAX(...) + 1` allocation. | Wall-clock `time(nullptr)` (`Now == LastConfigurationChange ? Now + 1 : Now`). | Avoids DB transaction/locking changes across MySQL/PgSQL/SQLite during MDU onboarding. |
| **FU-02: Strict `Devices` Promotion & Timeout Fix (`MDU-GW-03`, `AC-GW-01`)** | Stop `WaitForCommand` from setting `Cmd.Executed` before `wait_for`, and stop `Configure()`/`CompleteConfigureCommand()` from promoting `Devices.Configuration` on timeouts or non-2 errors. | `CompleteDeviceConfigurationChange()` still runs unless `ErrorCode == 2` or `!Cmd.Executed`. | Changing `WaitForCommand` / `CompleteDeviceConfigurationChange` affects legacy `POST /configure` semantics for existing AP/switch tooling. |
| **FU-03: `CommandManager` Retry-on-Disconnect & Concurrency (`MDU-GW-06`, `MDU-GW-07`, `AC-GW-04`)** | Keep `Executed == 0` until RPC reply (so `ClearQueue()` on disconnect doesn't orphan retries), unify `Mutex_` vs `LocalMutex_` on `OutStandingRequests_`, and prevent `RemoveOldCommands` from deleting prior pending commands. | Existing `CommandManager` scheduling, `SetCommandExecuted` on send, and `RemoveOldCommands` retained. | Modifying `CommandManager` lifecycle affects all queued device commands across OWGW. |
| **FU-04: `LookForUpgrade` & `Process_state` Fixes (`MDU-GW-02`, `MDU-GW-06`, `AC-GW-08`)** | Disable `D.UUID = UUID + 2` rewrite in `AP_LookForUpgrade.cpp`, add server-side stale-UUID superseding/fencing, and fix uninitialized `UpgradedUUID` in `AP_Process_state.cpp`. | Existing `LookForUpgrade` and `Process_state` behavior retained. | Preserves existing reconnect/auto-upgrade flows for legacy AP/switch fleets. |
| **FU-05: Durable `DeviceConfigHistory` Table (`MDU-GW-05`, `MDU-GW-06`, `AC-GW-05`)** | Add `DeviceConfigHistory` table and `Devices` `applied*`/`desired*`/`lastAllocatedUUID` columns for multi-version history retention. | Existing single-row `Devices` + `CommandList` tables retained without migrations. | Eliminates schema migration and multi-DB DDL rollout from the initial MDU release. |
| **FU-06: `POST /configure` Contract Enhancements (`MDU-GW-03`, `MDU-GW-06`)** | Return allocated `configurationUuid` + truthful `status` and optional `correlationId` in `POST /configure`, paired with OWPROV `SDK::GW::Device::Configure` updates. | Existing `POST /configure` request/response retained untouched. | Keeps OWPROV `SDK_gw.cpp` completely unchanged in this phase. |

---

## 8. Implementation Sequence (Suggested PR Breakdown)

1. **PR 1 — Kafka Outcome Events (`§5`):**
   - Add `DeviceConfigurationAppliedKafkaEvent` and `DeviceConfigurationFailedKafkaEvent` in `src/GWKafkaEvents.h`, plus the `Cmd.Details` extraction helper.
   - Wire into `RESTAPI_RPC::WaitForCommand` (`compress_cmd` fix + failure event), `CommandManager::CompleteConfigureCommand`, and timeout/expiry paths (`onJanitorTimer` / `RemoveTimedOutCommands`).
   - Unit/integration tests for `T-01`–`T-04`.
2. **PR 2 — REST Reconciliation API (`§4`):**
   - Add `configuration-state` command mapping in `ow_constants.h` / `APCommands`.
   - Implement `RESTAPI_device_commandHandler::GetConfigurationState()` reading `Devices`, `Connected()`, and `CommandList` (`GetNewestCommands`).
   - Tests for `T-05`–`T-06` and OpenAPI spec update (`openapi/owgw.yaml`).

---

## 9. External Sign-Off Checklist

- [ ] **OLG Firmware Team (`A-01`):** Confirm uCentral `configure` returns `result.status.error == 0` strictly upon committed apply and rejects stale `uuid <= lastAppliedUuid` after reboot.
- [ ] **MDU & Kafka Consumer Owners (`A-02`):** Confirm `unit.configuration_applied` and `unit.configuration_failed` schemas on `device_event_queue` and `GET /api/v1/device/{serialNumber}/configuration-state` satisfy MDU v0.2 Spec §9.1.
- [ ] **Architecture / OWPROV / MDU Owners (`A-03`):** Acknowledge that legacy OWGW items (`FU-01`–`FU-06`) are deferred to follow-up issues in order to keep initial MDU integration non-disruptive.
