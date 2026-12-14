# Mango Cloud MDU — OWGW Technical Specification

**Version:** 0.6  |  **Status:** Draft for engineering review (RF-01–RF-10, GW-86-01/02/03/05, Finding 2, Finding 4, Finding 8 & Finding 9 addressed)  
**Target repository:** `routerarchitects/ra-wlan-cloud-ucentralgw`  
**Requirements baseline:** [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md) (v0.1)  
**Design baseline:** Mango Cloud MDU – Subscriber Lifecycle and Network Activation Design Specification v0.2 (27 November 2026)  
**Cross-service PR references:** See **Cross-service reference PRs** (§1)

---

## 1. Purpose and scope

Integrate Mango Cloud MDU cleanly into OWGW (`ra-wlan-cloud-ucentralgw`) with minimal, non-invasive changes scoped strictly to:
1. **Read-only REST reconciliation** (`GET /api/v1/device/{serialNumber}/configuration-state`) over existing `Devices` and `CommandList` data (`MDU-GW-05`, `AC-GW-03`).
2. **Extended Kafka outcome event** (`unit.configuration_change` on `device_event_queue`) across sync, async/retry, timeout, and `compress_cmd` paths (`MDU-GW-04`, `AC-GW-02`).

**Out of scope:** No `configurationRevision`, no changes to `Devices` schema, no changes to `uuid` allocation (`SetPendingDeviceConfiguration`, deferred to follow-up `GW-86-03` / `#88`), `CommandManager` retry lifecycle, `AP_LookForUpgrade`, or `POST /configure`, and no entitlement/apartment/policy ownership in OWGW (targeted `CommandList.ConfigurationUUID` + `CommandConfigIndex` migration is permitted per `Finding 8`; all other legacy OWGW behaviors preserved untouched per **Section 6**).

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
- **Storage:** `Devices` (`UUID`, `Configuration`, `LastConfigurationChange`, `pendingUUID`, `pendingConfiguration`) and `CommandList` (`UUID`, `SerialNumber`, `Command`, `Status`, `Details`, `ErrorCode`, `ErrorText`, `Submitted`, `Executed`, `Completed`, `LastTry`, plus nullable `ConfigurationUUID` added per `Finding 8`) exist (`src/storage/storage_tables.cpp`).
- **Uncompressed command metadata:** `RESTAPI_device_commandHandler::Configure` (`:940-947`) writes uncompressed `{ serial, uuid, when, config }` into `Cmd.Details` *before* `compress_cmd` compresses `ConfigParams`.
- **Kafka & REST routers:** `GWKafkaEvents::Send()` publishes serial-keyed events to `device_event_queue` (`src/GWKafkaEvents.cpp`). `RESTAPI_device_commandHandler` is registered on both `RESTAPI_ExtRouter` and `RESTAPI_IntRouter` (`src/RESTAPI/RESTAPI_routers.cpp`).
- **uCentral `configure` protocol (`PROTOCOL.md:362-366`):** Defines strictly three `result.status.error` codes: `0` (applied as-is), `1` (applied with `rejected` substitutions; modified config active), and `2` (rejected and not applied).

### Assumptions requiring validation

| ID | Assumption | Impact if violated | Owner |
| :--- | :--- | :--- | :--- |
| **A-01** | OLG adheres to `PROTOCOL.md` (`0`/`1`/`2`), returns `ErrorCode == 2` whenever any MDU-critical policy cannot be enforced (returning `1` only when committed MDU policy remains active), and rejects `uuid <= lastAppliedUuid` after reboot. | Unverified locally (OLG repo external); `ErrorCode == 1` dropping MDU policy or reboot overwrite corrupts MDU state. | OLG firmware (§8) |
| **A-02** | MDU filters `unit.configuration_change` on `payload.status` (`SUCCESS` / `FAILED` / `TIMEDOUT`); OWLS/audit consumers check `payload.status == "SUCCESS"`. | Supersedes `unit.configuration_applied`/`failed` from `MDU-OWGW-Requirements.md` §3; misinterpretation breaks OWLS/MDU (`RF-09`). | MDU & OWLS (§8) |
| **A-03** | MDU operates within existing OWGW legacy behavior (`L-01`–`L-06`, §6), treats `"unknown"` conservatively via OWPROV re-deployment when `CommandList` evidence is deleted/pruned (`GW-86-01`), deduplicates best-effort Kafka events (`RF-04`), and accepts deferred `GW-86-03` follow-up risk on same-second/NTP UUID collisions. | Existing `time(nullptr)` UUID allocation, 120s timeout `Devices` promotion, and `RemoveOldCommands` pruning remain untouched by design. | Architecture / MDU (§8) |

---

## 3. REST reconciliation API (`GET /api/v1/device/{serialNumber}/configuration-state`)

### Implementation touchpoints
- **`src/framework/ow_constants.h` / `APCommands`:** Add `configuration_state` (`"configuration-state"`).
- **`src/storage/storage_tables.cpp` & `src/RESTObjects/RESTAPI_GWobjects.h` (`Finding 8` — Option C):**
  - Add nullable `ConfigurationUUID BIGINT NULL` to `CommandList` (and `CommandDetails` / `DB_Command_SelectFields` / `CommandDetailsRecordTuple`), storing the numeric uCentral configuration UUID separately from the string `UUID` primary key and keeping it `NULL` for non-`configure` commands.
  - Add non-unique composite index: `CREATE INDEX CommandConfigIndex ON CommandList (SerialNumber, Command, ConfigurationUUID);` (inline `INDEX` in MySQL `CREATE TABLE`, `CREATE INDEX IF NOT EXISTS` in PostgreSQL/SQLite, plus idempotent `ALTER TABLE` / index upgrade migrations across PostgreSQL, MySQL, and SQLite).
  - Backfill retained legacy `Command='configure' AND ConfigurationUUID IS NULL` rows idempotently in batches using validated top-level integer `Details.uuid` (leaving malformed or uncorrelatable rows `NULL`). Retain `CommandList.UUID` PK and `CommandListIndex (SerialNumber, Submitted)` unchanged; no `configurationRevision` is added.
- **`src/storage/storage_command.cpp` & `src/StorageService.h` (`RF-06`, `GW-86-05`, `Finding 8`):** Add/update:
  - Populate `Cmd.ConfigurationUUID` from the original allocated uCentral `uuid` at `configure` command creation (before `compress_cmd`) and persist/preserve it across `AddCommand()`, `UpdateExistingCommand()`, retries, updates, and recovery.
  - `GetConfigureCommandsByConfigUUID(SerialNumber, ConfigUUID, Cmds)` (device-type agnostic, no `LIMIT`): replaces `Details LIKE '%"uuid":<N>%'` with exact parameterized indexed lookup `SELECT ... FROM CommandList WHERE SerialNumber = ? AND Command = 'configure' AND ConfigurationUUID = ? ORDER BY Submitted DESC, UUID ASC`. Because `CommandConfigIndex` is non-unique, compare normalized `Details["config"]` across all returned records: if any records have conflicting configuration content or malformed `Details`, treat as **ambiguous** and return `"unknown"` (never arbitrarily picking the newest row); if multiple records share identical immutable config content (legitimate retries/duplicates), reconcile outcomes deterministically (`"applied"` if any row has canonical application evidence, else `"pending"` if any is pending, else latest `"timedout"` / `"failed"`).
  - `GetNewestConfigureCommands(SerialNumber, 1, Commands)` for the top-level `latestConfigureCommand` summary, reusing existing `CommandListIndex (SerialNumber, Submitted)` with zero impact on `GetNewestCommands()`.
- **`src/RESTAPI/RESTAPI_device_commandHandler.h/.cpp` (`RF-03`, `GW-86-01`, `GW-86-02`, `GW-86-05`, `Finding 8`):** Add `GetConfigurationState()` dispatched from `DoGet()` (mounted on `RESTAPI_ExtRouter` and `RESTAPI_IntRouter`). Enforce `if (!Internal_ && UserInfo_.userinfo.userRole != SecurityObjects::ROOT) return UnAuthorized(RESTAPI::Errors::ACCESS_DENIED);` (allows M2M `RESTAPI_IntRouter` and `ROOT` on `RESTAPI_ExtRouter`; blocks `SUBSCRIBER`, `ADMIN`, and regular user tokens). Calls `StorageService()->GetDevice(...)` (`404` if missing), `GetAPServer()->Connected(...)`, `GetNewestConfigureCommands(SerialNumber_, 1, ...)`, and (when `?uuid=<N>` is supplied) `GetConfigureCommandsByConfigUUID(SerialNumber_, N, ...)`.

### Contract
- **Query parameters:** `includeConfig` (`bool`, default `false` per `RF-03`; MDU MUST explicitly pass `?includeConfig=true` when inspecting configuration content), `uuid` (optional `uint64`). Device-type agnostic (`Finding 8`, `Finding 9`).
- **Response (`200 OK`, default `includeConfig=false` omits `configuration` from every section — `requested`, `controllerConfiguration`, `pendingConfiguration`, and `confirmedAppliedConfiguration`):**
  ```json
  {
    "serialNumber": "001122334455",
    "connected": true,
    "controllerConfiguration": {
      "configurationUuid": 1795779001,
      "lastConfigurationChange": 1795779000
    },
    "pendingConfiguration": {
      "configurationUuid": 1795779002
    },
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
- **Identity & evidence separation (`Finding 9`):** Never overload one `"configuration"` field across different UUIDs or evidence sources:
  - **`controllerConfiguration`:** Exposes `Devices.UUID`, `Devices.LastConfigurationChange`, and (only when `?includeConfig=true`) `Devices.Configuration`. Explicitly represents **controller-stored state**, **not** proof of actual gateway enforcement (legacy `L-02` can promote it on 120s timeout and `PUT /device` can write it directly without contacting the OLG).
  - **`pendingConfiguration`:** Present when `Devices.pendingUUID != 0` (or pending content exists); exposes `Devices.pendingUUID` and (only when `?includeConfig=true`) `Devices.pendingConfiguration`.
  - **`confirmedAppliedConfiguration` (optional, if exposed):** Only populated when backed by positive `CommandList` application evidence (`Completed != 0`, explicit valid numeric `error IN {0, 1}`), carrying its own explicit `configurationUuid` (and immutable `Cmd.Details["config"]` only when `?includeConfig=true`). Clearly distinguishes historical confirmed application from current gateway enforcement; if newer `pending`/timeout/`PUT /device` activity makes current enforcement uncertain, report current enforcement as `"unknown"` rather than inferring it from `controllerConfiguration`.
- **When `?uuid=<N>` is supplied:** Include `"requested": { "configurationUuid": N, "state": "<applied|pending|failed|timedout|unknown>", "commandUuid": "...", "errorCode": 0, "errorText": "" }` (and `"configuration"` only when `?includeConfig=true`), evaluated **strictly from positive `CommandList` evidence** (never inferring `"applied"` or `"superseded"` from `Devices.UUID` or `Devices.Configuration`):
  1. **If non-ambiguous matching `configure` command(s) are found in `CommandList` (`ConfigurationUUID == N`, identical `Details["config"]` across duplicates):**
     1. `Status` in `{"timedout", "expired"}` → `"timedout"`
     2. `Status` in `{"pending", "executed", "executing"}` (and `Completed == 0`) → `"pending"`
     3. `Completed != 0` AND well-formed `Results.status` JSON containing an explicit, non-null numeric `error` field AND `ErrorCode IN {0, 1}` (`< 2` per `PROTOCOL.md:362-365`, never trusting `CommandList.ErrorCode == 0` when `Results.status.error` is missing/malformed) → **`"applied"`** *(per `PROTOCOL.md:362-365`, `0` = full apply and `1` = applied with substitutions per `A-01`, matching OWGW `Devices` promotion `L-02` even if `?strict=true` got HTTP `400` / `Status="failed"`)*
     4. Else (`ErrorCode == 2` or any out-of-spec/unsupported `ErrorCode` outside `{0, 1}`, `Status == "failed"` without valid `Results.status`, or missing/malformed `Results`/`status`/`error`) → **`"failed"`** *(catches non-strict/async `ErrorCode == 2` saved with `Status="completed"`, non-retried disconnects, and missing/malformed replies)*
  2. **If no matching `configure` command is found in `CommandList` OR matching rows have conflicting config content (ambiguous)** (e.g., deleted by `RemoveOldCommands`, pruned by `StorageArchiver`, bypassed via `PUT /device`, or UUID collision):
     1. `N == Device.pendingUUID` (when not ambiguous) → `"pending"`
     2. Else → **`"unknown"`** (always **`HTTP 200 OK`** with full device/latest-command state per `RF-08`, `GW-86-01`, `GW-86-05`)
  - **When `?includeConfig=true`:**
    - `requested.configuration`: Return **only** the immutable `Cmd.Details["config"]` associated with requested UUID `N`, validated against the matching `CommandList` metadata (`ConfigurationUUID == N` and non-conflicting content). If `N` is missing, pruned, or ambiguous, return **`null`** (or omit `requested.configuration`); **never** substitute `Devices.Configuration` (`controllerConfiguration`) or `pendingConfiguration`, and never use `{}` as a missing-content sentinel.
    - `controllerConfiguration.configuration` and `pendingConfiguration.configuration` (if pending exists): Included strictly under their own labeled objects with their own UUIDs.
    - *Illustrative `?uuid=1001&includeConfig=true` response when `1001` is missing/pruned:*
      ```json
      {
        "requested": { "configurationUuid": 1001, "state": "unknown", "configuration": null },
        "controllerConfiguration": { "configurationUuid": 1002, "configuration": {} },
        "pendingConfiguration": { "configurationUuid": 1003, "configuration": {} }
      }
      ```
      *(Empty `{}` above illustrates non-empty config objects for `1002`/`1003`, not a missing-content sentinel.)*
- **Errors:** `400` (invalid serial/params), `401`/`403` (unauthorized / non-`Internal_` & non-`ROOT`), `404` (device `{serialNumber}` not found only).

---

## 4. Kafka outcome event (`unit.configuration_change`)

### Implementation touchpoints
- **`src/GWKafkaEvents.h`:** Extend `DeviceConfigurationChangeKafkaEvent` (`topic: device_event_queue`, `key: serialNumber`) to always set `serialNumber`, `configurationUuid`, `commandUuid`, `status` (`"SUCCESS"` | `"FAILED"` | `"TIMEDOUT"` per `RF-01`, `RF-09`), and on `"FAILED"` / `"TIMEDOUT"` include `errorCode` and `errorText`.
- **`src/CommandManager.h` & `src/CommandManager.cpp` (`Finding 2`):** Add defaulted immutable correlation fields (`ConfigurationUUID`, `UncompressedDetails`) to `CommandManager::CommandInfo` and `PostCommand()` / `PostCommandDisk()` so in-flight `configure` RPCs preserve their original numeric configuration UUID and uncompressed config payload across `RemoveOldCommands()`, async retries, reconnects, and `compress_cmd=true` (leaving retry scheduling, locking, and non-`configure` callers untouched).
- **Payload size & compression (`RF-10`, `Finding 2`, `Finding 9`):** Extract `configurationUuid` and `config` strictly from the command's immutable uncompressed `Details` (via `CommandInfo.UncompressedDetails` / `Cmd.Details` before `compress_cmd`), never from compressed `Params` or mutable `Devices.pendingUUID` / `Devices.Configuration`. On `"SUCCESS"`, check `os.str().size() + 1024 > KafkaManagerMaximumPayloadSize()` (`250,000` default) before embedding `configuration` (otherwise `configuration: "{}"`, `configurationTooBig: true` while retaining all correlation fields). For oversized Kafka reconciliation, MDU MUST query `GET .../configuration-state?uuid=<event.configurationUuid>&includeConfig=true` and validate `requested.configurationUuid == event.configurationUuid`, `requested.state == "applied"`, and `requested.configuration != null` before inspecting policy; missing/null `requested.configuration`, missing application evidence, or REST errors MUST fail closed (never use `controllerConfiguration` or `pendingConfiguration` to confirm the requested policy). On `"FAILED"` or `"TIMEDOUT"`, pass `config_ = nullptr` (omit `configuration`).
- **Consistent gateway-outcome predicate (`GW-86-02`, Finding 1, Finding 4):** Distinguish caller-specific HTTP response from canonical gateway outcome using a **single shared canonical application-outcome predicate** across synchronous completion (`RESTAPI_RPC::WaitForCommand`), asynchronous completion (`CommandManager::CompleteConfigureCommand`), REST reconciliation (`GetConfigurationState`), and Kafka (`unit.configuration_change`):
  - **Caller sync HTTP (`POST /configure?strict=true`):** Preserves legacy `L-02` caller contract (returns HTTP `400` and `CommandList.Status = "failed"` on any `ErrorCode != 0`).
  - **Canonical outcome (shared predicate for Kafka & REST):** Always reflects actual gateway application regardless of `?strict`, validating the raw `result` JSON object, `result.status` JSON object, and an **explicit, non-null numeric `error` field** (never relying on `Storage::CommandCompleted()`'s default `ErrorCode = 0` initialization when `status.error` is missing/malformed; `Storage::CommandCompleted()` and canonical evaluators must explicitly verify `result.status.error` presence and integer type):
    - **`SUCCESS` / `applied`:** `Completed != 0` (for persisted `CommandList` records) AND well-formed `result.status` with explicit valid numeric `error IN {0, 1}` (`< 2` per `PROTOCOL.md:362-366`: `0` = full apply, `1` = applied with `rejected` substitutions per `A-01`).
    - **`FAILED` / `failed`:** `error == 2` (or any out-of-spec/unsupported value outside `{0, 1}`), missing/malformed `result`/`status`/`error`, or non-retried disconnect (`Results` empty). Without positive confirmation of the required gateway policy (`SUCCESS` / `"applied"`), MDU must not proceed to PPSK provisioning.
- **Emission triggers:**
  - `RESTAPI_RPC::WaitForCommand`: Pass `Cmd.ConfigurationUUID` and uncompressed `Cmd.Details` into `CommandManager::PostCommand()` when `Command == configure`; extract `configurationUuid` and `config` from uncompressed `Cmd.Details` (not compressed `Params`); apply the shared canonical predicate to emit `"SUCCESS"` when `result.status` has explicit valid numeric `error IN {0, 1}` (even when `?strict=true` returns HTTP `400` to the sync caller), emit `"FAILED"` on `error == 2`, unsupported code, missing/malformed `result`/`status`/`error`, or non-retried disconnect, and emit nothing on `COMMAND_PENDING` (120s RPC timeout stays `pending` until OWGW flips to `timedout`/`expired`, `RF-01`).
  - `CommandManager::CompleteConfigureCommand` (**Immutable correlation, `Finding 2`**): Guard `result.status` and explicit numeric `status.error` defensively via the shared canonical predicate (`RF-05`, `Finding 4`). Resolve immutable command-to-configuration correlation (`device serial`, `commandUuid`, numeric `configurationUuid`, and uncompressed `config`) strictly from the RPC's bound `CommandInfo` (`Command.ConfigurationUUID`, `Command.UncompressedDetails`) or `GetCommand(Command.UUID, ...)`; **never fall back to `Devices.pendingUUID` or `Devices.Configuration`**. If original correlation is missing or ambiguous (e.g., after a process restart when `RemoveOldCommands()` already deleted the `completed=0` row), **fail closed**: log the correlation failure, **do not emit** a correlated `SUCCESS` or `FAILED` Kafka event against any other UUID, and leave REST reconciliation conservative (`"unknown"`). Otherwise emit `"SUCCESS"` when `result.status` has explicit valid numeric `error IN {0, 1}`, `"FAILED"` on `error == 2`, unsupported code, or invalid/missing `result`/`status`/`error`. *(Coordinate UUID-aware `Devices` state promotion/rollback in `CompleteDeviceConfigurationChange` / `RollbackDeviceConfigurationChange` with follow-up issue [`#88`](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/issues/88).)*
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
  - **T-01:** Sync `POST /configure` (`ErrorCode == 0` and partial apply `ErrorCode == 1`, including `?strict=true` returning HTTP `400` while device applied `ErrorCode == 1`) with `compress_cmd=false`, `compress_cmd=true`, and `> 250 KB` config emits `unit.configuration_change` (`status: "SUCCESS"`, correlation fields, and `configurationTooBig: true` when oversized) and reconciles via REST as `"applied"`.
  - **T-02 / T-04:** `ErrorCode == 2` or malformed/missing `result.status` emits Kafka `"FAILED"` and reconciles via REST as `"failed"` consistently across sync and async paths; `RemoveTimedOutCommands()`, `RemovedExpiredCommands()`, and `SetCommandTimedOut()` each emit `"TIMEDOUT"` (`errorCode: -1`) **once** without 30s repeats.
  - **T-03:** Offline/120s `COMMAND_PENDING` emits nothing while queued (`GetConfigurationState()` reports `"pending"` despite `L-02` `Devices.UUID` promotion), then emits `"SUCCESS"` on async apply (or `"TIMEDOUT"` on expiry). If a subsequent `configure` deletes the `completed=0` row via `RemoveOldCommands()`, `?uuid=<N>` returns `"unknown"` (never `"applied"`).
  - **T-05 / T-06:** `GET /api/v1/device/{serial}/configuration-state` enforces auth (`200` for `Internal_`/`ROOT`, `401`/`403` for `SUBSCRIBER`/`ADMIN`/regular tokens), omits config unless `?includeConfig=true`, returns `200` (`state: "unknown"`) when `?uuid` is missing from `CommandList` (even if `Devices.UUID == N` or `Device.UUID > N`) vs `404` when device is missing, finds target `uuid` well beyond `50+` `configure` commands via `CommandConfigIndex` (`GW-86-05`, `Finding 8`), and existing AP/switch/OWLS tests pass.
  - **T-07 (`Finding 2` — Immutable correlation & no `pendingUUID` fallback):** Covers deleted command metadata (`RemoveOldCommands()` deleting `cmd-A`'s `completed=0` row when newer `cmd-B` arrives and sets `Devices.pendingUUID = B`), stale/late replies for `cmd-A`, async retries (`PostCommandDisk()`), and `compress_cmd=true` commands: verifies a late reply for `A` emits Kafka outcome strictly for `A` (never generating an application outcome for `B`), and when both `CommandInfo` and `CommandList` metadata are unavailable (e.g., post-restart with deleted row), logs the correlation failure, emits no Kafka event, and REST reconciles conservatively as `"unknown"`.
  - **T-08 (`Finding 8` — Indexed `ConfigurationUUID` & Option C migration):** Covers fresh installs and idempotent schema upgrades across PostgreSQL, MySQL, and SQLite; legacy `Details.uuid` backfill (valid vs. malformed rows left `NULL`); `NULL` for non-`configure` rows; `compress_cmd=true`; retry correlation; identical-content duplicate records vs. conflicting-content ambiguous records (`"unknown"`, never arbitrarily picking newest); missing UUIDs; lookups well beyond 50 commands; and query-plan/performance verification (`CommandConfigIndex` used, no `Details` table scan) under realistic MDU history.
  - **T-09 (`Finding 9` — Identity-separated REST reconciliation & oversized Kafka fail-closed):** Covers default `includeConfig=false` omitting `configuration` from every section (`requested`, `controllerConfiguration`, `pendingConfiguration`, `confirmedAppliedConfiguration`), matching historical command (`requested.configuration` matches `N`), pruned/missing command (`requested.state = "unknown"` and `requested.configuration = null` while `controllerConfiguration` and `pendingConfiguration` retain their own UUIDs/content), ambiguous duplicate records (`requested.state = "unknown"`, `requested.configuration = null`), timeout-promoted `controllerConfiguration` (`L-02`) not misreported as confirmed enforcement, and oversized Kafka reconciliation querying `?uuid=<event.configurationUuid>&includeConfig=true` and failing closed when `requested.configuration` is `null` or `state != "applied"` (device-type agnostic).

---

## 6. Out-of-scope legacy OWGW behavior (unchanged)

The legacy OWGW components below are intentionally left untouched; this specification covers only MDU integration into the existing workflow (no broader OWGW refactoring or follow-up tickets are implied):

| ID | Legacy Area (Out of Scope) | Existing Behavior Preserved Untouched |
| :--- | :--- | :--- |
| **L-01** | `uuid` allocation (`SetPendingDeviceConfiguration`, `RESTAPI_device_handler`) | Wall-clock `time(nullptr)` / `Utils::Now()` allocation retained (`MDU-GW-02`, `AC-GW-07`); atomic monotonic allocator (`GW-86-03`) deferred to follow-up ticket. |
| **L-02** | `Configure()` / `WaitForCommand()` promotion & `ErrorCode != 2` handling | `Cmd.Executed` set before `wait_for`; rollback only on `ErrorCode == 2` (`MDU-GW-03`, `AC-GW-01`). |
| **L-03** | `CommandManager` scheduler, `RemoveOldCommands`, and mutex locking | Existing retry scheduling, `SetCommandExecuted` on send, `RemoveOldCommands`, and locking retained (`MDU-GW-06`, `07`); `CommandInfo` and `PostCommand()` / `PostCommandDisk()` add only defaulted immutable correlation metadata (`ConfigurationUUID`, `UncompressedDetails`) for `configure` commands without altering scheduler/retry behavior or non-`configure` callers. |
| **L-04** | `AP_LookForUpgrade` & `AP_Process_state` sync paths | Existing `LookForUpgrade` and `Process_state` behavior retained untouched (`MDU-GW-02`, `06`, `08`). |
| **L-05** | Existing `Devices` & `CommandList` schema | Existing `Devices` table, `CommandList.UUID` primary key, `CommandListIndex (SerialNumber, Submitted)`, retention, and legacy command APIs retained unchanged (`MDU-GW-05`, `06`, `AC-GW-05`); targeted migration adds only nullable `CommandList.ConfigurationUUID` and non-unique `CommandConfigIndex` per `Finding 8` (Option C). |
| **L-06** | `POST /configure` & OWPROV `SDK_gw.cpp` contracts | Existing `POST /configure` request/response and OWPROV client contract retained untouched. |

---

## 7. Review decisions log

*Rules: Record only unique review findings and their final engineering decisions. Completely overlapping comments are ignored; partially overlapping comments reference the related finding ID.*

| ID | Review Finding | Partial Overlap | Decision | Resolution / Spec Impact |
| :--- | :--- | :--- | :--- | :--- |
| **RF-01** | Timeout vs. confirmed command failure | — | Clarify & Keep Legacy | Keep legacy `WaitForCommand()`/`Configure()` untouched (`L-02`). Emit Kafka `status: "TIMEDOUT"` (`errorText: "Command timed out"`) only when command transitions to `timedout`/`expired` (§4); REST `?uuid` uses command-first precedence so `pending`/`timedout` beats early 120s `Devices.UUID` promotion (§3). |
| **RF-02** | False `applied` status & legacy promotion | Partial: RF-01, RF-07, GW-86-01, GW-86-02 | Superseded by `GW-86-01` / `GW-86-02` | Legacy `Devices` promotion untouched (`L-02`), but REST reconciliation never infers `"applied"` from `Devices.UUID` (`GW-86-01`), and `"SUCCESS"`/`"applied"` requires `Completed != 0` + valid `Results.status` + `ErrorCode IN {0, 1}` per `PROTOCOL.md:362-366` (`GW-86-02`, gated on `A-01`). |
| **RF-03** | Full config exposure on REST (`includeConfig=true`) | — | Address Now | Enforce `Internal_` or `SecurityObjects::ROOT` auth check in `GetConfigurationState()` (blocking `SUBSCRIBER`, `ADMIN`, regular tokens on `ExtRouter`) and default `includeConfig=false` (§3). |
| **RF-04** | Kafka reliability, duplicates & terminal-state consistency | Partial: RF-01 | Address Now (Targeted) | Guard transactional `SELECT` (`Command='configure'`) + `UPDATE` with `AND Status IN ('pending', 'executed', 'executing')` in `RemoveTimedOutCommands()`, `RemovedExpiredCommands()`, and `SetCommandTimedOut()` (`Completed` stays `0`, prevents 30s repeats and `'expired'->'timedout'` overwrites). `KafkaManager` stays best-effort + MDU idempotency/REST (§4). |
| **RF-05** | Inconsistent definition of command success | Partial: RF-02, GW-86-02 | Superseded by `GW-86-02` | Unified Kafka/REST predicate (`Completed != 0` + valid `result.status` + `ErrorCode IN {0, 1}` per `PROTOCOL.md`); guard `Status->has("error")` in `CompleteConfigureCommand()` (§4); legacy `Devices` table promotion stays `L-02`. |
| **RF-06** | `GetNewestCommands(..., 20)` query limit | Partial: GW-86-05 | Superseded by `GW-86-05` / `Finding 8` | Keep `GetNewestConfigureCommands(..., 1)` only for `latestConfigureCommand`; `?uuid=<N>` uses indexed `GetConfigureCommandsByConfigUUID()` with no `LIMIT 20` (§3). |
| **RF-07** | `superseded` status based on UUID ordering | Partial: RF-02, RF-08, GW-86-01 | Superseded by `GW-86-01` | Removed `Device.UUID > N -> "superseded"` fallback; missing `CommandList` evidence returns `"unknown"` (§3). |
| **RF-08** | Inconsistent behavior for unknown UUIDs (`404` vs `200`) | Partial: RF-07 | Clarify Spec | Remove `"or 404 TBD"`: return `404 Not Found` **only** when `{serialNumber}` does not exist; return `200 OK` with full device state and `requested.state = "unknown"` when `{serialNumber}` exists (§3). |
| **RF-09** | Reusing `unit.configuration_change` for failures | — | Clarify & Gate (`A-02`) | Reuse `unit.configuration_change` for `status` in `{"SUCCESS", "FAILED", "TIMEDOUT"}` (§4); requires explicit `A-02` sign-off confirming MDU filters on `payload.status` and OWLS checks `payload.status == "SUCCESS"`. |
| **RF-10** | Oversized config (`configurationTooBig`) & reconciliation | Partial: RF-04, Finding 9 | Clarify Spec | Retain compact correlation fields + `configurationTooBig: true` (`RF-04`); MDU must query `?uuid=<event.configurationUuid>&includeConfig=true`, verify `requested.state == "applied"` and `requested.configuration != null`, and fail closed on missing content/evidence or REST error (§4, `Finding 9`). |
| **GW-86-01** | False `applied` confirmation via `Device.UUID` / missing command row | Partial: RF-01, RF-02, RF-07 | Address Now | Require positive `CommandList` evidence (`Completed != 0`, valid `Results.status`, `ErrorCode IN {0, 1}` per `PROTOCOL.md`) for `"applied"`; never infer `"applied"` from `Devices.UUID`/`Devices.Configuration`; return `"unknown"` when evidence is unavailable (§3). |
| **GW-86-02** | Partial config (`ErrorCode != 2`) & sync/async/strict predicate mismatch | Partial: RF-02, RF-05 | Address Now (`PROTOCOL.md` `0/1/2`) | Separate caller sync HTTP `?strict=true` (`400`) from canonical gateway outcome: across sync, async, Kafka, and REST, `Completed != 0` + valid `result.status` + `ErrorCode IN {0, 1}` (per `PROTOCOL.md:362-366`, gated on `A-01`) → `"SUCCESS"`/`"applied"`; `ErrorCode == 2` (or `> 2`) or missing `result.status` → `"FAILED"`/`"failed"`. |
| **GW-86-03** | Duplicate/non-monotonic UUIDs in `SetPendingDeviceConfiguration()` | — | Deferred (Follow-up) | Defer atomic monotonic per-gateway UUID allocator (`L-01`) to a follow-up ticket; tracked in §8 (`A-03`). |
| **GW-86-05** | Reconciliation limited to latest 20 configurations | Partial: RF-06, GW-86-01, Finding 8 | Superseded by `Finding 8` (Option C) | Removed `LIMIT 20`; superseded `Details LIKE '%"uuid":<N>%'` with indexed `CommandList.ConfigurationUUID` lookup (`GetConfigureCommandsByConfigUUID()`, §3), returning `"unknown"` if unavailable or ambiguous. |
| **Finding 2** | Incorrect configuration-result correlation when command metadata is unavailable (`Devices.pendingUUID` fallback) | Partial: GW-86-03 | Address Now (No Fallback) | Removed unsafe `Devices.pendingUUID` fallback in `CompleteConfigureCommand()` (§4). Bind immutable `ConfigurationUUID` and uncompressed `Cmd.Details` onto `CommandManager::CommandInfo` at `PostCommand()` / `PostCommandDisk()` dispatch across sync, async/retry, reconnect, and `compress_cmd=true` paths; if original correlation is missing or ambiguous, log and fail closed (emit no Kafka outcome against another UUID; REST returns `"unknown"`). Added `T-07` (§5) and coordinated `#88` (§8) for UUID-aware `Devices` state completion/rollback. |
| **Finding 4** | Non-zero or missing error codes falsely confirming application (`GW-86-02` / `CommandCompleted` default-`0`) | Partial: RF-02, RF-05, GW-86-02 | Address Now (`{0, 1}` + explicit `error` validation) | Defined a single shared canonical application-outcome predicate across sync, async, REST, and Kafka (§3, §4): requires well-formed `result.status` with an **explicit, non-null numeric `error` field** (never trusting `Storage::CommandCompleted()`'s default `ErrorCode = 0` when `status.error` is missing/malformed). Whitelists `ErrorCode IN {0, 1}` (`< 2` per `PROTOCOL.md` / `A-01`) as confirmed `SUCCESS`/`"applied"` and treats `2`, unsupported codes, or missing/malformed `result`/`status`/`error` as `FAILED`/`"failed"`, gating MDU PPSK provisioning on positive confirmation (no additional test cases added to §5 per scope). |
| **Finding 8** | Unbounded `Details LIKE` scan on reconciliation; single-row `LIMIT 1` hides duplicate/conflicting configs | Partial: RF-06, GW-86-05 | Address Now (Option C) | Updated §§1, 3, 5, 6 (`L-05`) to add nullable `CommandList.ConfigurationUUID` (`BIGINT`, `NULL` for non-`configure`), non-unique `CommandConfigIndex (SerialNumber, Command, ConfigurationUUID)`, idempotent MySQL/PG/SQLite migrations + batched legacy `Details.uuid` backfill, and exact `GetConfigureCommandsByConfigUUID()` lookup. Conflicting config content across matching rows is treated as ambiguous (`"unknown"`); identical-content duplicates reconcile deterministically. Added `T-08` (§5). |
| **Finding 9** | Ambiguous configuration content in REST reconciliation (`Devices.Configuration` fallback) | Partial: RF-03, RF-10, GW-86-01 | Address Now | Separated `GET /configuration-state` bodies by identity and evidence source into `requested`, `controllerConfiguration`, `pendingConfiguration`, and optional `confirmedAppliedConfiguration` (§3); `requested.configuration` returns strictly `N`'s validated `Cmd.Details["config"]` or `null` when missing/pruned/ambiguous (never falling back to `Devices.Configuration`). Kept `includeConfig=false` default omitting configuration from every section, updated oversized Kafka reconciliation (`RF-10`, §4) to fail closed unless `requested.state == "applied"` and `requested.configuration != null`, added `T-09` (§5), and noted OWPROV/MDU alignment (§8 `A-02`). |

---

## 8. External sign-off items

- [ ] **OLG Firmware (`A-01`):** Confirm `ErrorCode == 2` strictly on rejected/uncommitted configure, `ErrorCode IN {0, 1}` (`< 2` per `PROTOCOL.md`) only when committed MDU policy is active (otherwise MDU must not proceed to PPSK provisioning), and post-reboot `uuid <= lastAppliedUuid` rejection.
- [ ] **MDU & OWLS (`A-02`):** Confirm `unit.configuration_change` (`payload.status` in `SUCCESS` / `FAILED` / `TIMEDOUT`, with OWLS gating on `"SUCCESS"`), explicit `?uuid=<event.configurationUuid>&includeConfig=true` usage for oversized Kafka reconciliation, and `GET /api/v1/device/{serialNumber}/configuration-state` identity-separated contract (`requested` / `controllerConfiguration` / `pendingConfiguration`, where `"unknown"` or `requested.configuration == null` fails closed and triggers conservative MDU/OWPROV re-reconciliation).
- [ ] **Architecture / OWPROV / MDU (`A-03`):** Acknowledge that legacy OWGW behaviors (`L-01`–`L-06`) remain untouched for this MDU integration, and track [`#88`](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/issues/88) (`GW-86-03`: atomic, durable, monotonic per-gateway UUID allocator in `SetPendingDeviceConfiguration()` and `RESTAPI_device_handler::DoPut()`, plus UUID-aware `CompleteDeviceConfigurationChange()` / `RollbackDeviceConfigurationChange()`).
