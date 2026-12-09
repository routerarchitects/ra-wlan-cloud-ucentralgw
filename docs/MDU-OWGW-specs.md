# Mango Cloud MDU — OWGW Technical Specification

**Version:** 0.5  |  **Status:** Draft for engineering review (Review Findings RF-01–RF-10 resolved)  
**Target repository:** `routerarchitects/ra-wlan-cloud-ucentralgw`  
**Requirements baseline:** [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md) (v0.1)  
**Design baseline:** Mango Cloud MDU – Subscriber Lifecycle and Network Activation Design Specification v0.2 (27 November 2026)  
**Cross-service PR references:** See **Cross-service reference PRs** (§1)

---

## 1. Purpose and scope

Integrate Mango Cloud MDU cleanly into OWGW (`ra-wlan-cloud-ucentralgw`) with minimal, non-invasive changes scoped strictly to:
1. **Read-only REST reconciliation** (`GET /api/v1/device/{serialNumber}/configuration-state`) over existing `Devices` and `CommandList` data (`MDU-GW-05`, `AC-GW-03`).
2. **Extended Kafka outcome event** (`unit.configuration_change` on `device_event_queue`) across sync, async/retry, timeout, and `compress_cmd` paths (`MDU-GW-04`, `AC-GW-02`).

**Out of scope:** No DB schema/migration changes, no `configurationRevision`, no changes to `uuid` allocation (`SetPendingDeviceConfiguration`), `CommandManager` retry lifecycle, `AP_LookForUpgrade`, or `POST /configure`, and no entitlement/apartment/policy ownership in OWGW (legacy OWGW behaviors preserved untouched per **Section 6**).

| Requirement / AC | Status | Coverage |
| :--- | :--- | :--- |
| `MDU-GW-01` | Existing | Existing `POST /api/v1/device/{serialNumber}/configure` delivery/queue retained. |
| `MDU-GW-04`, `AC-GW-02` | In scope | Extended `unit.configuration_change` event on `device_event_queue` (§4). |
| `MDU-GW-05`, `AC-GW-03` | In scope | Read-only `GET /api/v1/device/{serialNumber}/configuration-state` (§3). |
| `MDU-GW-08`, `AC-GW-06` | In scope | Existing auth, credential protection, and AP/switch/OWLS compatibility (§5). |
| `MDU-GW-02`, `03`, `06`, `07`, `AC-GW-01`, `04`, `05`, `07`, `08` | Out of scope (Legacy) | Existing OWGW behavior preserved untouched; not modified for MDU integration (§6). |

### Cross-service reference PRs

Reviewers (human and AI) should cross-reference the sibling PRs below to verify end-to-end Mango Cloud MDU alignment:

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

## 2. Assumptions and prerequisites

### Confirmed capabilities (verified in codebase)
- **Storage:** `Devices` (`UUID`, `Configuration`, `LastConfigurationChange`, `pendingUUID`, `pendingConfiguration`) and `CommandList` (`UUID`, `SerialNumber`, `Command`, `Status`, `Details`, `ErrorCode`, `ErrorText`, `Submitted`, `Executed`, `Completed`, `LastTry`) already exist (`src/storage/storage_tables.cpp`).
- **Uncompressed command metadata:** `RESTAPI_device_commandHandler::Configure` (`:940-947`) writes uncompressed `{ serial, uuid, when, config }` into `Cmd.Details` *before* `compress_cmd` compresses `ConfigParams`.
- **Kafka & REST routers:** `GWKafkaEvents::Send()` publishes serial-keyed events to `device_event_queue` (`src/GWKafkaEvents.cpp`). `RESTAPI_device_commandHandler` is registered on both `RESTAPI_ExtRouter` and `RESTAPI_IntRouter` (`src/RESTAPI/RESTAPI_routers.cpp`).

### Assumptions requiring validation

| ID | Assumption | Impact if violated | Owner |
| :--- | :--- | :--- | :--- |
| **A-01** | OLG returns `ErrorCode == 2` strictly on rejected/uncommitted configure, non-`2` (`0` or partial accept) only when committed MDU policy is active, and rejects `uuid <= lastAppliedUuid` after reboot. | Unverified locally (OLG repo external); false non-`2` acceptance or reboot overwrite corrupts MDU state. | OLG firmware (§8) |
| **A-02** | MDU filters `unit.configuration_change` on `payload.status` (`SUCCESS` / `FAILED` / `TIMEDOUT`); OWLS/audit consumers check `payload.status == "SUCCESS"`. | Supersedes `unit.configuration_applied`/`failed` from `MDU-OWGW-Requirements.md` §3; misinterpretation breaks OWLS/MDU (`RF-09`). | MDU & OWLS (§8) |
| **A-03** | MDU operates within existing OWGW legacy behavior (`L-01`–`L-06`, §6), reconciles within `CommandList` retention, deduplicates best-effort Kafka events (`RF-04`), and inspects `configuration` JSON on `superseded` (`RF-07`). | Existing `time(nullptr)` UUID allocation, 120s timeout `Devices` promotion, and `RemoveOldCommands` pruning remain untouched by design. | Architecture / MDU (§8) |

---

## 3. REST reconciliation API (`GET /api/v1/device/{serialNumber}/configuration-state`)

### Implementation touchpoints
- **`src/framework/ow_constants.h` / `APCommands`:** Add `configuration_state` (`"configuration-state"`).
- **`src/storage/storage_command.cpp` & `src/StorageService.h` (`RF-06`):** Add `GetNewestConfigureCommands(SerialNumber, HowMany, Commands)` querying `WHERE SerialNumber=? AND Command='configure' ORDER BY Submitted DESC` (`LIMIT 20`), reusing existing `CommandListIndex (SerialNumber, Submitted)` with zero schema changes and zero impact on `GetNewestCommands()`.
- **`src/RESTAPI/RESTAPI_device_commandHandler.h/.cpp` (`RF-03`):** Add `GetConfigurationState()` dispatched from `DoGet()` (mounted on `RESTAPI_ExtRouter` and `RESTAPI_IntRouter`). Enforce `if (!Internal_ && UserInfo_.userinfo.userRole != SecurityObjects::ROOT) return UnAuthorized(RESTAPI::Errors::ACCESS_DENIED);` (allows M2M `RESTAPI_IntRouter` and `ROOT` on `RESTAPI_ExtRouter`; blocks `SUBSCRIBER`, `ADMIN`, and regular user tokens). Calls `StorageService()->GetDevice(...)` (`404` if missing), `GetAPServer()->Connected(...)`, and `StorageService()->GetNewestConfigureCommands(SerialNumber_, 20, ...)`, extracting `configurationUuid` from `Cmd.Details` (`"uuid"`).

### Contract
- **Query parameters:** `includeConfig` (`bool`, default `false` per `RF-03`; MDU MUST explicitly pass `?includeConfig=true` when inspecting device configuration), `uuid` (optional `uint64`).
- **Response (`200 OK`, default `includeConfig=false` omits `configuration` and `pendingConfiguration`; included only when `?includeConfig=true`):**
  ```json
  {
    "serialNumber": "001122334455",
    "connected": true,
    "configurationUuid": 1795779001,
    "lastConfigurationChange": 1795779000,
    "pendingConfigurationUuid": 1795779002,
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
- **When `?uuid=<N>` is supplied:** Include `"requested": { "configurationUuid": N, "state": "<applied|pending|failed|timedout|superseded|unknown>", "commandUuid": "...", "errorCode": 0, "errorText": "" }`, evaluated in **command-first precedence** (preventing legacy 120s `Devices.UUID` promotion under `L-02` from masking `timedout`/`pending` without changing legacy `Configure()`):
  1. Matching `configure` command has `Status` in `{"timedout", "expired"}` → `"timedout"`
  2. Matching `configure` command has `ErrorCode == 2` or `Status == "failed"` → `"failed"`
  3. `N == Device.pendingUUID` or matching `configure` command has `Status` in `{"pending", "executed", "executing"}` → `"pending"`
  4. `N == Device.UUID` → `"applied"` (covers `ErrorCode == 0` and non-`2` partial apply per `RF-02`)
  5. `Device.UUID > N` → `"superseded"` (`RF-07`; MDU must fetch `?includeConfig=true` to verify policy)
  6. Else → `"unknown"` (always **`HTTP 200 OK`** with full device/latest-command state per `RF-08`)
- **Errors:** `400` (invalid serial/params), `401`/`403` (unauthorized / non-`Internal_` & non-`ROOT`), `404` (device `{serialNumber}` not found only).

---

## 4. Kafka outcome event (`unit.configuration_change`)

### Implementation touchpoints
- **`src/GWKafkaEvents.h`:** Extend `DeviceConfigurationChangeKafkaEvent` (`topic: device_event_queue`, `key: serialNumber`) to always set `serialNumber`, `configurationUuid`, `commandUuid`, `status` (`"SUCCESS"` | `"FAILED"` | `"TIMEDOUT"` per `RF-01`, `RF-09`), and on `"FAILED"` / `"TIMEDOUT"` include `errorCode` and `errorText`.
- **Payload size & compression (`RF-10`):** Extract `configurationUuid` and `config` from uncompressed `Cmd.Details` (fixing `compress_cmd = true`). On `"SUCCESS"`, check `os.str().size() + 1024 > KafkaManagerMaximumPayloadSize()` (`250,000` default) before embedding `configuration` (otherwise `configuration: "{}"`, `configurationTooBig: true` while retaining all correlation fields; MDU MUST explicitly call `GET .../configuration-state?includeConfig=true` and fail closed on REST error). On `"FAILED"` or `"TIMEDOUT"`, pass `config_ = nullptr` (omit `configuration`).
- **Emission triggers:**
  - `RESTAPI_RPC::WaitForCommand`: Emit `"SUCCESS"` on `ErrorCode != 2` with valid `result.status` in non-strict mode (`RF-02`; matches `Devices` promotion for `ErrorCode == 0` or partial-apply non-`2`); emit `"FAILED"` on `ErrorCode == 2`, `?strict=true` with `ErrorCode != 0`, missing `result`/`status`, or non-retried disconnect; emit nothing on `COMMAND_PENDING` (120s RPC timeout stays `pending` until OWGW flips to `timedout`/`expired`, `RF-01`).
  - `CommandManager::CompleteConfigureCommand`: Guard `Status->has("error")` defensively when constructing the Kafka event (`RF-05`); look up `Cmd.Details` via `GetCommand(Command.UUID, ...)` (fallback `Devices.pendingUUID`); emit `"SUCCESS"` on `Error != 2` (valid `result.status`), `"FAILED"` on `Error == 2` or invalid/missing `result`/`status`.
  - Timeout / Expiry (`RF-01`, `RF-04`): In **`RemoveTimedOutCommands()`**, **`RemovedExpiredCommands()`** (offline `Executed = 0` expiries), and **`SetCommandTimedOut()`** (`src/storage/storage_command.cpp`), restrict both transactional `SELECT` (`Command = 'configure'`) and `UPDATE` with **`AND Status IN ('pending', 'executed', 'executing')`**. Emit `"TIMEDOUT"` (`errorCode: -1`, `errorText: "Command timed out"`) once per command transition (`Completed` remains `0`; prevents 30s duplicate emission and `'expired' -> 'timedout'` overwrites). `KafkaManager` stays best-effort async; MDU deduplicates idempotently and reconciles via REST.

### Event schemas
```json
{
  "type": "unit.configuration_change",
  "timestamp": 1795779000,
  "payload": {
    "serialNumber": "001122334455",
    "configurationUuid": 1795779001,
    "commandUuid": "a3f1c2d4-...",
    "status": "SUCCESS",
    "configuration": { "...uncompressed uCentral JSON..." }
  }
}
```
*(Oversized `SUCCESS`: `"configuration": "{}"`, `"configurationTooBig": true`. Failure: `"status": "FAILED"`, `"errorCode": 2`, `"errorText": "..."`, no `configuration`. Timeout/expiry: `"status": "TIMEDOUT"`, `"errorCode": -1`, `"errorText": "Command timed out"`, no `configuration`.)*

---

## 5. Compatibility, security and verification

- Preserve existing `POST /configure`, `GET /device/{serial}`, `GET /commands`, OWSEC/internal auth, and AP/switch workflows; restrict `GET /configuration-state` to `Internal_` or `ROOT`, default `includeConfig=false`, omit `configuration` on `FAILED`/`TIMEDOUT` Kafka events, and never log secrets.
- **Verification cases:**
  - **T-01:** Sync `POST /configure` (`ErrorCode == 0` and non-`2` partial apply `ErrorCode == 1`) with `compress_cmd=false`, `compress_cmd=true`, and `> 250 KB` config emits `unit.configuration_change` (`status: "SUCCESS"`, correlation fields, and `configurationTooBig: true` when oversized).
  - **T-02 / T-04:** `ErrorCode == 2` / malformed reply emits `"FAILED"`; `RemoveTimedOutCommands()`, `RemovedExpiredCommands()`, and `SetCommandTimedOut()` each emit `"TIMEDOUT"` (`errorCode: -1`) **once** without 30s repeats.
  - **T-03:** Offline/120s `COMMAND_PENDING` emits nothing while queued (`GetConfigurationState()` reports `"pending"` via command-first precedence despite `L-02`), then emits `"SUCCESS"` on async apply (or `"TIMEDOUT"` on expiry).
  - **T-05 / T-06:** `GET /api/v1/device/{serial}/configuration-state` enforces auth (`200` for `Internal_`/`ROOT`, `401`/`403` for `SUBSCRIBER`/`ADMIN`/regular tokens), omits config unless `?includeConfig=true`, returns `200` (`state: "unknown"`) when `?uuid` is missing vs `404` when device is missing, and survives `20+` non-`configure` telemetry commands (`RF-06`); existing AP/switch/OWLS tests pass with zero DB changes.

---

## 6. Out-of-scope legacy OWGW behavior (unchanged)

The legacy OWGW components below are intentionally left untouched; this specification covers only MDU integration into the existing workflow (no broader OWGW refactoring or follow-up tickets are implied):

| ID | Legacy Area (Out of Scope) | Existing Behavior Preserved Untouched |
| :--- | :--- | :--- |
| **L-01** | `uuid` allocation (`SetPendingDeviceConfiguration`, `RESTAPI_device_handler`) | Wall-clock `time(nullptr)` / `Utils::Now()` allocation retained (`MDU-GW-02`, `AC-GW-07`). |
| **L-02** | `Configure()` / `WaitForCommand()` promotion & `ErrorCode != 2` handling | `Cmd.Executed` set before `wait_for`; rollback only on `ErrorCode == 2` (`MDU-GW-03`, `AC-GW-01`). |
| **L-03** | `CommandManager` scheduler, `RemoveOldCommands`, and mutex locking | Existing retry scheduling, `SetCommandExecuted` on send, command replacement, and locking retained (`MDU-GW-06`, `07`). |
| **L-04** | `AP_LookForUpgrade` & `AP_Process_state` sync paths | Existing `LookForUpgrade` and `Process_state` behavior retained untouched (`MDU-GW-02`, `06`, `08`). |
| **L-05** | Existing `Devices` & `CommandList` schema | Existing tables and retention retained with zero schema migrations (`MDU-GW-05`, `06`, `AC-GW-05`). |
| **L-06** | `POST /configure` & OWPROV `SDK_gw.cpp` contracts | Existing `POST /configure` request/response and OWPROV client contract retained untouched. |

---

## 7. Review decisions log

*Rules: Record only unique review findings and their final engineering decisions. Completely overlapping comments are ignored; partially overlapping comments reference the related finding ID.*

| ID | Review Finding | Partial Overlap | Decision | Resolution / Spec Impact |
| :--- | :--- | :--- | :--- | :--- |
| **RF-01** | Timeout vs. confirmed command failure | — | Clarify & Keep Legacy | Keep legacy `WaitForCommand()`/`Configure()` untouched (`L-02`). Emit Kafka `status: "TIMEDOUT"` (`errorText: "Command timed out"`) only when command transitions to `timedout`/`expired` (§4); REST `?uuid` uses command-first precedence so `pending`/`timedout` beats early 120s `Devices.UUID` promotion (§3). |
| **RF-02** | False `applied` status & legacy promotion | Partial: RF-01, RF-07 | Align w/ OWGW | Non-`2` errors (e.g., `ErrorCode == 1` partial apply) are treated as `SUCCESS` to match OWGW `Devices` promotion (`L981`, `L139`); 120s stays `pending` until flipped to `timedout` (`RF-01`). Gate non-`2` semantics via `A-01`. |
| **RF-03** | Full config exposure on REST (`includeConfig=true`) | — | Address Now | Enforce `Internal_` or `SecurityObjects::ROOT` auth check in `GetConfigurationState()` (blocking `SUBSCRIBER`, `ADMIN`, regular tokens on `ExtRouter`) and default `includeConfig=false` (§3). |
| **RF-04** | Kafka reliability, duplicates & terminal-state consistency | Partial: RF-01 | Address Now (Targeted) | Guard transactional `SELECT` (`Command='configure'`) + `UPDATE` with `AND Status IN ('pending', 'executed', 'executing')` in `RemoveTimedOutCommands()`, `RemovedExpiredCommands()`, and `SetCommandTimedOut()` (`Completed` stays `0`, prevents 30s repeats and `'expired'->'timedout'` overwrites). `KafkaManager` stays best-effort + MDU idempotency/REST (§4). |
| **RF-05** | Inconsistent definition of command success | Partial: RF-02 | Deferred / Ignored | Ignore legacy predicate discrepancy for now (rare edge case); still guard `Status->has("error")` when building Kafka events in `CompleteConfigureCommand()` (§4). |
| **RF-06** | `GetNewestCommands(..., 20)` query limit | — | Address Now | Add `GetNewestConfigureCommands(..., 20)` filtering `WHERE SerialNumber=? AND Command='configure' ORDER BY Submitted DESC` using existing `CommandListIndex (SerialNumber, Submitted)` (§3). Leaves `GetNewestCommands()` and schema untouched. |
| **RF-07** | `superseded` status based on UUID ordering | Partial: RF-02, RF-08 | Deferred / Ignored | Keep `Device.UUID > N` → `"superseded"` as-is after command-first checks (§3). MDU must still inspect `configuration` via `?includeConfig=true` rather than inferring apt policy from UUID ordering alone (`A-03`). |
| **RF-08** | Inconsistent behavior for unknown UUIDs (`404` vs `200`) | Partial: RF-07 | Clarify Spec | Remove `"or 404 TBD"`: return `404 Not Found` **only** when `{serialNumber}` does not exist; return `200 OK` with full device state and `requested.state = "unknown"` when `{serialNumber}` exists (§3). |
| **RF-09** | Reusing `unit.configuration_change` for failures | — | Clarify & Gate (`A-02`) | Reuse `unit.configuration_change` for `status` in `{"SUCCESS", "FAILED", "TIMEDOUT"}` (§4); requires explicit `A-02` sign-off confirming MDU filters on `payload.status` and OWLS checks `payload.status == "SUCCESS"`. |
| **RF-10** | Oversized config (`configurationTooBig`) & reconciliation | Partial: RF-04 | Clarify Spec | Retain compact correlation fields + `configurationTooBig: true` (`RF-04`); MDU must explicitly pass `?includeConfig=true` (per `RF-03` default `false`) for policy inspection and fail closed on REST error (§4). |

---

## 8. External sign-off items

- [ ] **OLG Firmware (`A-01`):** Confirm `ErrorCode == 2` strictly on rejected configure, non-`2` only when committed MDU policy is active, and post-reboot `uuid <= lastAppliedUuid` rejection.
- [ ] **MDU & OWLS (`A-02`):** Confirm `unit.configuration_change` (`payload.status` in `SUCCESS` / `FAILED` / `TIMEDOUT`, with OWLS gating on `"SUCCESS"`), explicit `?includeConfig=true` usage, and `GET /api/v1/device/{serialNumber}/configuration-state` contract.
- [ ] **Architecture / OWPROV / MDU (`A-03`):** Acknowledge that legacy OWGW behaviors (`L-01`–`L-06`) remain untouched and `RF-05` / `RF-07` are left unchanged for this MDU integration.
