# MDU — OWGW Technical Specification

**Version:** 0.15  |  **Status:** Signed off for engineering implementation (`A-01`–`A-03` confirmed; `MDU → OWPROV → OWGW` truthful HTTP responses, `unit.configuration_change` Kafka outcomes, decoupled MDU PPSK + operational alerts [`Finding 23`], and explicit deferral of dedicated OWGW reconciliation API & automated recovery per `mango-mdu-service#52`)

---

## 0. Review scope & guidelines

> [!IMPORTANT]
> **Mandatory reviewer scope (human and AI reviewers):** This specification is scoped **exclusively** to integrating **Mango Cloud MDU** into OWGW (`ra-wlan-cloud-ucentralgw`) via the **`MDU → OWPROV → OWGW` `POST /configure` contract** and the **extended `unit.configuration_change` Kafka outcome event**, while keeping existing OWGW internals intact (§6).

**Primary objective of this specification:** Enable a reliable **happy path and core operational MDU cases** (`MDU → OWPROV → OWGW POST /configure` with `240s` synchronous wait → `OWPROV` `Status` + `ErrorCode` mapping → decoupled MDU PPSK onboarding with durable operational alerts → asynchronous `unit.configuration_change` Kafka outcomes across sync, queued/retry, `LookForUpgrade`, and `4h` timeout paths) with minimal, surgical changes to OWGW.

**Strict review rules (human and AI reviewers):**
1. **Do NOT raise findings on pre-existing legacy OWGW behavior (§6 `L-01`–`L-06`):** Legacy behaviors (`time(nullptr)` UUID allocation `L-01`, `L-02` `Devices` promotion, `AP_LookForUpgrade`, `AP_Process_state`, unrelated command types, and existing scheduler/retry/pruning mechanics) are intentionally preserved and out of scope unless a defect directly breaks the core MDU flow or causes a critical security failure.
2. **Do NOT flag rare concurrency edge cases, theoretical micro-races, or low-probability legacy gaps:** Do not block this specification on rare legacy multi-replica/clock-skew/sub-millisecond race conditions, speculative legacy-only edge cases unrelated to MDU confirmation, or full OWGW architectural rewrites. Broader legacy hardening belongs to follow-up tickets (`#88`, `#74`).
3. **Focus review comments exclusively on:**
   - Correctness of the **happy path and primary failure/timeout/async flows** (§§1–4).
   - Cross-service contract alignment across **MDU ↔ OWPROV ↔ OWGW ↔ OWLS** (`POST /configure` `Status`/`ErrorCode` mapping, decoupled MDU PPSK/alert behavior, Kafka payload, and upstream `>240s` timeout compatibility).
   - Security boundaries (no leaked secrets in `errorText`, omit `configuration` on `"failed"`/`"timedout"`) and internal consistency across this document.

---

## 1. Purpose and scope

Integrate Mango Cloud MDU into OWGW (`ra-wlan-cloud-ucentralgw`) with minimal changes scoped strictly to:
1. **`MDU → OWPROV → OWGW` request/response contract (§3):** `POST /api/v1/device/{serialNumber}/configure` with a `240s` synchronous wait, explicit `OWPROV` inspection of both `Status` and `ErrorCode` (avoiding raw `HTTP 200` false success), and decoupled MDU PPSK creation with durable operational alerts (`Finding 23`).
2. **Extended Kafka outcome event (`unit.configuration_change` on `device_event_queue`, §4):** Truthful async confirmation across sync (`<= 240s`), queued offline/scheduler (`PostCommandDisk`), `LookForUpgrade` re-push, `compress_cmd`, and `4h` timeout/`10m` janitor expiry paths (`MDU-GW-04`, `AC-GW-02`).

**Design rationale (`Finding 10` / `#74` alignment):** OWGW extends the existing `unit.configuration_change` event rather than introducing a second `unit.configuration_deployment_result` stream (`#74`), because `mango-mdu-service#40` already consumes `unit.configuration_change` and Mango Operator UI receives deployment status and alerts from MDU Service over WebSocket. Publishing non-success events on `unit.configuration_change` is gated behind a consumer audit and consumer-first migration (§4, §8).

### Scope boundary: Current release vs. Deferred (`mango-mdu-service#52`)

| Functionality | Current Release | Responsibility / Boundary |
| :--- | :--- | :--- |
| **Truthful OWGW HTTP responses** | **In scope** | `POST /configure` (`240s` wait) + `OWPROV` `Status`/`ErrorCode` normalization (§3). |
| **Kafka application outcomes** | **In scope** | Extended `unit.configuration_change` (`"success"` / `"failed"` / `"timedout"`, sanitized `errorText` summary on `error == 1`/`2`, §4). |
| **Durable MDU operational alerts** | **In scope** | Canonical `Property / Venue / Device` operational alerts in MDU for rejections/timeouts/`error == 1` (`Finding 23`, `#52`). |
| **Dedicated OWGW reconciliation REST API** | **Deferred** | No dedicated endpoint (e.g., `GET /api/v1/device/{serialNumber}/configuration-state` or `#74` bulk status API) will be added to OWGW for this release. *(Pre-existing `GET /api/v1/command/{commandUUID}` and `GET /api/v1/commands` remain untouched per `L-05` if MDU ever elects a quick manual/future check.)* |
| **Missing Kafka event recovery** | **Deferred** | Automated recovery loops / REST polling for lost Kafka or `pending_sync` workflows are deferred per `#52`; missing or ambiguous outcomes stay unconfirmed without reporting false gateway readiness. |
| **REST-based reconciliation** | **Deferred** | Automated REST gateway-reconciliation workers are deferred to future requirements (`#52`). |
| **Automated policy redeployment** | **Deferred** | Automated retries of failed gateway deployments and controlled OWPROV policy redeployment are deferred per `#52`; failures surface via durable alerts for operator visibility/manual remediation. |

**Out of scope summary:** Zero changes to `Devices` or `CommandList` DB schemas (`L-05`), no `configurationRevision`, no dedicated OWGW reconciliation API, no changes to `uuid` allocation (`L-01`), `AP_LookForUpgrade`/`AP_Process_state` (`L-04`), `RemoveOldCommands()`/`GetReadyToExecuteCommands()`/`StorageArchiver` pruning/scheduler (`L-03`), `WaitForCommand()` persistence timing (`L-02`), or `POST /configure` wire format, and no entitlement/apartment/policy/alert ownership in OWGW (see **§6**).

| Requirement / AC | Status | Coverage |
| :--- | :--- | :--- |
| `MDU-GW-01` | Existing + Tuned | Existing `POST /api/v1/device/{serialNumber}/configure` delivery/queue with `240s` sync wait and `OWPROV` `Status`/`ErrorCode` mapping (§3). |
| `MDU-GW-04`, `AC-GW-02` | In scope | Extended truthful `unit.configuration_change` event on `device_event_queue` across sync/async/timeout paths (§4). |
| `MDU-GW-08`, `AC-GW-06` | In scope | Existing auth, credential/secret protection, and AP/switch/OWLS compatibility (§5). |
| `L-01`–`L-06` | Out of scope (Legacy) | Existing OWGW behavior preserved untouched (§6). |

### Cross-service reference PRs

| Service / Repo | PR / Issue | Status | Role in MDU Flow & Relevance to OWGW |
| :--- | :--- | :--- | :--- |
| **MDU Service** (`mango-mdu-service`) | [`#40`](https://github.com/routerarchitects/mango-mdu-service/pull/40) / [`#52`](https://github.com/routerarchitects/mango-mdu-service/issues/52) | Merged / Issue | Defines `MDU-MDU-01`–`24`. `#52` decouples authorized PPSK creation from gateway outcomes (`Finding 23`; older explicit-failure PPSK-blocking text in `#52` to be aligned), stores Property/Venue/Device alerts, consumes `unit.configuration_change` by `(serialNumber, configurationUUID)`, keeps missing/ambiguous outcomes unconfirmed (deferring REST recovery/auto-redeploy), and pushes Operator UI updates via WebSocket. |
| **OWPROV** (`ra-wlan-cloud-owprov`) | [`#144`](https://github.com/routerarchitects/ra-wlan-cloud-owprov/pull/144) | Merged | Defines `MDU-PROV-01`–`18`. Builds property VLAN/OLG configs, calls OWGW `POST /configure`, and normalizes `Status` + `ErrorCode` for MDU (`MDU-PROV-15`/`AC-PROV-10` to align with decoupled PPSK). |
| **OWSEC** (`ra-wlan-cloud-ucentralsec`) | [`#36`](https://github.com/routerarchitects/ra-wlan-cloud-ucentralsec/pull/36) | Merged | Owns subscriber identity creation, email verification, and token validation (upstream of gateway provisioning). |
| **OWSUB / User Portal** (`ra-wlan-cloud-userportal`) | [`#91`](https://github.com/routerarchitects/ra-wlan-cloud-userportal/pull/91) | Merged | Owns subscriber portal APIs and decoupled entitlement vs. provisioning status display (`MDU-MDU-10`). |
| **RADIUSDesk** (`rdcore`) | [`#6`](https://github.com/routerarchitects/rdcore/pull/6) | Merged | Owns PPSK creation/revocation (`POST /api/v1/ppsk/ensure-active`, `GET /api/v1/ppsk/operations/{operationId}`). |
| **Billing Service** (`mango-billing-service`) | [`#75`](https://github.com/routerarchitects/mango-billing-service/pull/75) | External / Private | Owns subscriptions and `BILLING_ENTITLEMENT_CHANGED` (`billing_lifecycle`, `accessValidUntil`). |
| **OWGW Upstream Draft** (`wlan-cloud-ucentralgw`) | [`#444`](https://github.com/Telecominfraproject/wlan-cloud-ucentralgw/pull/444) | Closed | Early upstream draft superseded locally by [MDU-OWGW-Requirements.md](./MDU-OWGW-Requirements.md). |

---

## 2. Assumptions and prerequisites

### Confirmed capabilities (verified in codebase)
- **Storage (`src/storage/storage_tables.cpp`):** `Devices` and `CommandList` tables/indexes exist and require zero schema changes.
- **Uncompressed command metadata (`src/RESTAPI/RESTAPI_device_commandHandler.cpp:940-947`):** `Configure()` writes uncompressed `{ serial, uuid, when, config }` into `Cmd.Details` *before* `compress_cmd` compresses `ConfigParams`.
- **OWPROV caller gap (`ra-wlan-cloud-owprov/src/sdks/SDK_gw.cpp:239-250`):** Currently calls `/configure` with a `60,000 ms` (`60s`) timeout, `strict=false`, and checks only `ResponseStatus == HTTP_OK` without inspecting `Status` or `ErrorCode`.
- **Kafka (`src/GWKafkaEvents.cpp`):** `GWKafkaEvents::Send()` publishes serial-keyed events asynchronously to `device_event_queue`.
- **uCentral `configure` protocol (`PROTOCOL.md:341-372`):** `configure` responses carry `result.serial`, `result.uuid`, and `result.status` (`error` in `{0, 1, 2}`: `0` = applied as-is; `1` = applied with `rejected` substitutions; `2` = rejected/not applied with optional `rejected` array `{ parameter, reason, substution }`). (`ra-wlan-cloud-owprov/src/Tasks/VenueConfigUpdater.h:22` reads `results.status.rejected`.)

### Agreed assumptions & cross-service contracts (`A-01`–`A-03` confirmed)

| ID | Confirmed Contract / Assumption | Fallback / Safeguard | Owner |
| :--- | :--- | :--- | :--- |
| **A-01** | OLG adheres to `PROTOCOL.md:341-372` (`result.serial`, `result.uuid`, `status.error` in `0`/`1`/`2`), returns `ErrorCode == 2` whenever any MDU-critical policy cannot be enforced (returning `1` only when committed MDU policy remains active), and rejects `uuid <= lastAppliedUuid` after reboot. | OWGW requires explicit `error == 0` or `1` (`configure.kafka.allow_error1_success` defaults to `true` for non-strict/async; `?strict=true` emits `"failed"`), emitting `errorCode: 1` + sanitized `errorText` in both cases. | OLG firmware (§8, Confirmed) |
| **A-02** | Cross-service alignment of `mango-mdu-service#52` and `MDU-PROV-15`/`AC-PROV-10` with `Finding 23` (decoupled PPSK creation, durable `Property / Venue / Device` alerts, deferred REST recovery/auto-redeploy, and missing/ambiguous outcomes kept unconfirmed); MDU correlates `unit.configuration_change` on explicit `payload.status` via `(serialNumber, configurationUUID)` precedence (§3) and ignores status-less legacy events; OWLS and audited `device_event_queue` subscribers upgrade **before** OWGW emits non-success events. | Un-upgraded consumers misread `"failed"`/`"timedout"` as config changes; `configure.kafka.emit_non_success` defaults to `true` (set to `false` in config if deploying before consumer rollout completes). | MDU, OWLS, Operator UI & Audit (§8, Confirmed) |
| **A-03** | Legacy OWGW behaviors (`L-01`–`L-06`) and existing `GET /command/{commandUUID}`/`GET /commands` remain untouched with no new reconciliation API; `OWPROV` inspects both `Status` and `ErrorCode` truthfully (`applied` / `pending` / `failed`, never converting `error == 2` into `applied`/`pending`); caller/proxy timeouts (`OWPROV SDK_gw.cpp` `60s` → `>240s`, `userportal` `90s`, LBs) and OWGW HTTP worker pools (`RESTAPI_IntServer`/`ExtServer`) accommodate `240s` + overhead (`Finding 15`). | `60s` OWPROV client timeouts drop valid `configure` replies; raw `HTTP 200` checks turn `ErrorCode == 2` rejections (`strict=false`) into false `applied` readiness. | Architecture / OWPROV / MDU (§8, Confirmed) |

---

## 3. End-to-End `MDU → OWPROV → OWGW` Request/Response Flow & Decoupled MDU Contract

### Core principles (`Finding 23` & `#52` alignment)
- **OWGW remains strictly truthful:** Never emits `"success"` when offline, on `240s` expiry, or on failure, and never turns `error == 2` into `"success"` or `"pending"`. **No Kafka event is emitted at `240s` wait expiry**; `"timedout"` emits only at **`4h` (`commandTimeOut_`) expiry** (or `10m` async janitor timeout). Otherwise, every confirmed reply emits `"success"` or `"failed"`, and `error == 1`/`2` includes `errorCode` + sanitized `errorText` (summarizing `status.text` and sanitized `rejected` items without a separate `rejected[]` array) so MDU can store an operational alert for that `configurationUUID`. No MDU alert storage lives in OWGW.
- **OWPROV normalizes OWGW responses accurately:** Inspects `Status` + `ErrorCode` (never just HTTP `200`, which legacy `?strict=false` returns even when `ErrorCode == 2` or `Status == "failed"`).
- **MDU decouples PPSK creation from gateway outcomes & stores operational alerts:** MDU **shall not block otherwise authorized PPSK creation solely because gateway configuration is `pending`, `timedout`, or `failed` (rejected)**, while preserving occupancy authorization, entitlement/deadline, isolation, and revocation fences. Gateway readiness remains strictly separate from PPSK existence: missing, ambiguous, pending, or rejected policies never report `"applied"`, and failures/timeouts/`error == 1` substitutions raise a durable operational alert. Automated REST reconciliation and automated OWPROV redeployment/retries remain deferred (§1).

### OWGW `POST /configure` Response Matrix (`RESTAPI_RPC::WaitForCommand`)

| Device / Execution Scenario | OWGW HTTP Status | OWGW `Cmd.Status` | OWGW `Cmd.ErrorCode` | Kafka `unit.configuration_change` | OWPROV → MDU Result | MDU Action (Decoupled PPSK + Operational Alert) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Online, `<= 240s`, valid `serial`/`uuid`, `error == 0`** | `200 OK` | `"completed"` | `0` | **Immediate:** `"success"` | `applied` (`commandUUID`, `configurationUUID`) | Proceed to authorized PPSK; mark gateway **`"applied"`**; resolve active alert for current config |
| **Online, `<= 240s`, valid `serial`/`uuid`, `error == 1`** *(partial apply with `rejected`)* | `200 OK` *(or `400` if `?strict=true`)* | `"completed"` / `"failed"` (`strict`) | `1` | **Default (`allow_error1_success=true`, non-strict/async):** `"success"` (`errorCode: 1`, sanitized `errorText`).<br>**If `?strict=true` or `allow_error1_success=false`:** **`"failed"`** (`errorCode: 1`, sanitized `errorText`, no `configuration`; flag controls Kafka classification only). | `applied` *(non-strict)* or `failed` *(?strict=true)* | Proceed to authorized PPSK; mark gateway **`"applied_with_warnings"` / `"failed"`** and **store operational alert with `errorText`** |
| **Online, `<= 240s`, `error >= 2`** (`strict=false`) | **`200 OK`** | `"completed"` | **`2`** *(or `>= 2`)* | **Immediate:** **`"failed"`** (`errorCode`, sanitized `errorText`, no `configuration`) | `failed` (`errorCode`, `errorText`) | Proceed to authorized PPSK; mark gateway **`"failed"`** (not enforced) and **store durable operational alert** |
| **Online, `<= 240s`, malformed `result`/`status`, JSON-RPC `error`, or `serial`/`uuid` mismatch** | **`200 OK`** *(or `400` if `?strict=true`)* | `"failed"` | `1` | **Immediate:** **`"failed"`** (`errorCode: -1` or signed JSON-RPC `error.code`, sanitized `errorText`) | `failed` (sanitized confirmation error) | Proceed to authorized PPSK; mark gateway **`"failed"`** (unconfirmed) and **store durable operational alert** |
| **Online, `240s` wait expires (`Executed != 0`)** | `200 OK` | `"pending"` | `0` | **NO emit at `240s`.** Emits later on `LookForUpgrade` reply (`"success"`/`"failed"`) or at **`4h` expiry** / `10m` janitor (`"timedout"`) | `pending` (`commandUUID`, `configurationUUID`) | Proceed to authorized PPSK; mark gateway **`"pending_sync"`** (unconfirmed — never report `applied`); update/alert on later Kafka |
| **Device offline / `when > 0` / `SendFrame` fail (`Executed == 0`)** | `200 OK` | `"pending"` | `0` | **NO emit yet.** Emits later on `PostCommandDisk()` reply (`"success"`/`"failed"`) or **`4h` expiry** (`"timedout"`) | `pending` (`commandUUID`, `configurationUUID`) | Proceed to authorized PPSK; mark gateway **`"pending_sync"`** (unconfirmed); update/alert on later Kafka |
| **Schema invalid (`ConfigBlockInvalid`), `DeviceIsAlreadyBusy`, or `?strict=true` fail** | `400 Bad Request` | Error / `"failed"` | `0` / nonzero | None *(or `"failed"` if `?strict=true` RPC failed after dispatch)* | `failed` | Proceed to authorized PPSK; mark gateway **`"failed"`** (unconfirmed) and **store durable operational alert** |

### Required OWPROV & MDU Contract Rules
1. **OWPROV (`ra-wlan-cloud-owprov/src/sdks/SDK_gw.cpp` & deploy API):**
   - Bump `/configure` HTTP client timeout from `60,000 ms` to **`> 240,000 ms`** (`250,000`–`260,000 ms`, `Finding 15`, `A-03`).
   - Map `(Status == "completed" && (ErrorCode == 0 || ErrorCode == 1))` → `applied` *(for `ErrorCode == 1`, forward `errorText` warning)*; `(Status == "pending")` → `pending`; everything else (`HTTP != 200`, `Status == "failed"`, `ErrorCode >= 2`) → `failed`, forwarding `commandUUID` and `configurationUUID` (`Details.uuid`) to MDU.
2. **MDU Service (`mango-mdu-service`):**
   - **Correlation key (`LookForUpgrade` safety):** Correlate Kafka events by **`(serialNumber, configurationUUID)`**, not solely initial `commandUUID`, because a `LookForUpgrade` re-push creates a new `CMD_UUID_2` for the same `configurationUUID`.
   - **Two-level outcome precedence (zero new IDs/tables/event types):** Separate command audit logs (`commandUUID`) from gateway status (`configurationUUID`):
     - *Cross-UUID:* Track `targetConfigurationUUID`; events for older/non-current UUIDs NEVER overwrite current status or active alerts.
     - *Same-UUID (`"success"` > `"failed"` / `"timedout"` > `"pending_sync"`):* Once `"success"` confirms `N`, a late `"timedout"`/`"failed"` from another attempt (`CMD-A`) on `N` is logged in audit only and NEVER downgrades `"applied"`; conversely, `"success"` after `"timedout"` on `N` promotes `N` → `"applied"`.
   - **Durable operational alerts & status transitions (`Finding 23`, `#52`):**
     - Store `"failed"` / `"timedout"` and `error == 1` `rejected` details as a **canonical device/configuration alert** aggregated to `Property / Venue / Device` (avoiding 3 duplicate records), exposed via Operator UI backend, deduplicated by `eventId`, retaining correlation + sanitized `errorText`/`rejected`, and preserving history.
     - Resolve matching active alerts only on verified current `"success"` (`error == 0`, or clean re-apply). Never treat missing, ambiguous, `"pending_sync"`, or rejected outcomes as `"applied"`/enforced. *(Any future or manual OWPROV recovery targets only the current authorized policy without creating duplicate PPSKs or charges.)*
   - **HTTP vs. Kafka race idempotency:** Apply monotonic transitions per `(serialNumber, configurationUUID)` so a slightly slower OWPROV `pending` HTTP return never overwrites an already-received terminal Kafka outcome.

---

## 4. Kafka outcome event (`unit.configuration_change`)

### Implementation touchpoints
- **`src/GWKafkaEvents.h/.cpp` (`Finding 10`, `Finding 23`):** Extend `DeviceConfigurationChangeKafkaEvent` (`topic: device_event_queue`, `key: serialNumber`) as the single canonical outcome event (shared with MDU and Operator UI via MDU WebSocket). Always set `serialNumber`, `commandUUID`, `configurationUUID`, `eventId` (dedup UUID), `status` (`"success"` | `"failed"` | `"timedout"`), and top-level epoch `timestamp`. Whenever `errorCode != 0` (`error == 1` — even when emitted as `"success"` — or `error >= 2`), confirmation mismatch, JSON-RPC `error`, or timeout/expiry, include `errorCode` (`int64`; `-1` on timeout/expiry, malformed replies, and identity mismatches; signed `error.code` on JSON-RPC `error`) and sanitized `errorText` (summarizing `status.text` and sanitized `rejected` entries without a separate `rejected[]` array) without leaking credentials, PSKs, passwords, keys, tokens, certificates, or sensitive `substution` values, and distinguishing rejection vs. `error == 1` substitution vs. identity mismatch vs. timeout without fabricating reasons.
  - **Rolling-upgrade, ordering & consumer-first rollout (`A-02`):** `"success"` retains `configuration` (or `"configuration": "{}"`, `"configurationTooBig": true` if `os.str().size() + 1024 > KafkaManagerMaximumPayloadSize()` `250,000` default); `"failed"`/`"timedout"` pass `config_ = nullptr`. MDU rejects status-less legacy messages as positive confirmation. `configure.kafka.emit_non_success` defaults to `true` (set to `false` in `owgw.properties` if deploying before **OWLS**, **MDU Service**, and audited `device_event_queue` subscribers are upgraded).
- **`configure` `240s` wait & single-owner completion (`Finding 2`, `Finding 15`):**
  - Increase the `configure` synchronous RPC wait in `src/RESTAPI/RESTAPI_device_commandHandler.cpp` from `120,000 ms` to **`240,000 ms` (`240s`)** (configurable via `configure.timeout`), leaving other commands, `command.retry` (`120s`), scheduler (`30s`), janitor (`2m`/`10m`), and expiry (`4h`) untouched. Release `DeviceIsAlreadyBusy` on completion or `240s` expiry; late replies to removed RPCs are ignored.
  - Preserve existing command lifecycle (`L-02`–`L-04`): `QueueConfigureCommand()`, `StartConfigureDispatch()`, `MarkConfigureSent()`, `AP_LookForUpgrade`, `RemoveOldCommands()`, `StorageArchiver`, and `Executed` semantics (`0` = eligible for 30s retry; nonzero on `240s` expiry = not auto-redispatched) remain intact — no `UncompressedDetails` retained in `CommandInfo`.
  - **Single-owner correlation (`CommandManager::CompleteConfigureCommand()`):** All `configure` replies (sync `WaitForCommand()`, async `PostCommandDisk()`, and `LookForUpgrade()`) route through `CommandManager::CompleteConfigureCommand()`. `CommandManager::run()` keeps the matched RPC entry in `OutStandingRequests_` under `LocalMutex_` across PK lookup `StorageService()->GetCommand(Command.UUID, Cmd)` (reading uncompressed `Cmd.Details` `uuid` and `config` without `Devices.pendingUUID` fallback), evaluation, conditional `CompleteConfigureRecord()`, and `ResolveConfigureAcknowledgement()`. It then captures the waiter and Kafka outcome data, erases `OutStandingRequests_` under `LocalMutex_`, unlocks `LocalMutex_`, and **after unlocking** constructs/publishes `EmitConfigureOutcomeKafkaEvent()` and notifies the waiter once (failing closed with no Kafka emit if `GetCommand()` or metadata fails). Sync `WaitForCommand()` reloads the persisted `CommandList` row via `GetCommand()` after `rpc_future.get()` to build the HTTP response.
- **Single canonical gateway-outcome predicate (`GW-86-02`, `Finding 4`, `Finding 12`, `F7`, `F9`):**
  - **Caller sync HTTP (`?strict=true`):** Preserves `HTTP 400` and `CommandList.Status = "failed"` on `ErrorCode != 0`, and emits Kafka `"failed"` when `strict=true`.
  - **Canonical outcome predicate (`ConfigureOutcomeEvaluator`):** Validate expected `Cmd.SerialNumber` and `Cmd.Details["uuid"]`, then validate raw reply JSON (forwarding both `result` and authenticated WebSocket top-level JSON-RPC `error` in `AP_Connection.cpp`): `result.serial` == normalized `Cmd.SerialNumber`, `result.uuid` == valid nonzero lossless `uint64` == `Cmd.Details["uuid"]`, and `result.status` contains an **explicit, non-null integer `error` field** (never trusting `Storage::CommandCompleted()`'s default `ErrorCode = 0`):
    - **`"success"`:** Matching `result.serial` + `result.uuid` AND explicit integer `error == 0`, OR `error == 1` when `configure.kafka.allow_error1_success` is `true` (default) and not `?strict=true` (attaching `errorCode: 1` and sanitized `errorText` for MDU alerts; `Devices` promotes `error == 0` and `error == 1` to avoid `LookForUpgrade` loops).
    - **`"failed"`:** `error >= 2`, `error == 1` with `?strict=true` or `allow_error1_success=false`, top-level JSON-RPC `error: { code, message }`, unexpected/malformed/missing `error`/`status`/`result`, or `result.serial`/`result.uuid` mismatch (`errorCode: -1`).
- **Emission triggers (persist outcome BEFORE publishing):**
  - `CommandManager::CompleteConfigureCommand()` persists via conditional `Storage::CompleteConfigureRecord()` (`WHERE UUID=? AND Command='configure' AND Completed=0 AND Status IN ('pending','executing','executed')`) **strictly BEFORE** calling `ResolveConfigureAcknowledgement()` and `EmitConfigureOutcomeKafkaEvent()`. Zero affected rows (`Transitioned == false`) skips both `Devices` mutation and Kafka emission; `WaitForCommand()` emits **nothing** on `COMMAND_PENDING` (`240s` expiry or offline queue).
  - Timeout / Expiry (`RF-01`, `RF-04`, `F10`): **No `"timedout"` emit at `240s`.** In **`RemoveTimedOutCommands()`** (`4h` dispatched), **`RemovedExpiredCommands()`** (`4h` offline `Executed = 0`), and **`SetCommandTimedOut()`** (`10m` async janitor), use bounded `LIMIT 100` batches for `configure` and guard `UPDATE` with **`AND Completed=0 AND Status IN ('pending', 'executed', 'executing')`**, emitting `"timedout"` (`errorCode: -1`, `errorText: "Command timed out"`) **once** after commit while keeping non-`configure` (including `upgrade` `'retrying'`) SQL untouched. `KafkaManager` remains best-effort async.

### Event schemas
```json
{
  "type": "unit.configuration_change",
  "timestamp": 1795779000,
  "payload": {
    "serialNumber": "001122334455",
    "commandUUID": "a3f1c2d4-...",
    "configurationUUID": 1795779001,
    "eventId": "e9c4a1b2-...",
    "status": "success",
    "configuration": { "...uncompressed uCentral JSON..." }
  }
}
```
```json
{
  "type": "unit.configuration_change",
  "timestamp": 1795581000,
  "payload": {
    "serialNumber": "001122334455",
    "commandUUID": "example-command-uuid",
    "configurationUUID": 123456,
    "eventId": "f4b8d9c1-...",
    "status": "failed",
    "errorCode": 1,
    "errorText": "Partial configuration rejected: radios[0].channel (unsupported channel)"
  }
}
```
*(On `"success"`, `configuration` is retained or `"configuration": "{}"`, `"configurationTooBig": true` if oversized; when `error == 1` emits `"success"`, `errorCode: 1` and sanitized `errorText` are also attached. On `"failed"` / `"timedout"`, `configuration` is omitted and `errorCode` + sanitized `errorText` are included.)*

---

## 5. Security & verification matrix

- Preserve existing `POST /configure`, `GET /device/{serial}`, `GET /command/{commandUUID}`, `GET /commands`, OWSEC/internal auth, and AP/switch workflows; sanitize `errorText` and `rejected`, never leak credentials/PSKs/secrets, and omit `configuration` on `"failed"`/`"timedout"`.
- **Verification cases:**
  - **T-01 (`RF-10`, `Finding 4`, `Finding 12`, `Finding 23` — Sync `"success"`, `error == 1`, `compress_cmd`, oversized):** Sync `POST /configure` (`result.serial` + `result.uuid` matching, `error == 0`, plus `error == 1` returning `"success"` + `errorCode: 1` + sanitized `errorText` when `?strict=false` and `allow_error1_success=true`, vs. `"failed"` + `errorCode: 1` + sanitized `errorText` when `?strict=true` or `allow_error1_success=false`) across `compress_cmd=false`, `compress_cmd=true`, and `> 250 KB` (`configurationTooBig: true`) persists outcome **before** publishing Kafka.
  - **T-02 (`RF-04`, `Finding 4`, `Finding 12`, `Finding 23` — Canonical failures, sanitized `errorText`, & `4h`/`10m` timeout-once):** `error >= 2` (with `status.text`/`rejected` summary), unexpected nonzero `error`, `?strict=true` `error == 1`, top-level JSON-RPC `error`, missing/malformed/non-numeric/null `result`/`status`/`error`, or `result.serial`/`result.uuid` mismatches (`errorCode: -1`) persist outcome **before** publishing Kafka `"failed"` (without leaking secrets/keys/tokens or trusting `CommandCompleted` default `ErrorCode=0`) across sync, async, and compressed paths; **zero Kafka emit at `240s` expiry**, while `RemoveTimedOutCommands()` (`4h`), `RemovedExpiredCommands()` (`4h`), and `SetCommandTimedOut()` (`10m` janitor) each emit `"timedout"` (`errorCode: -1`) **once**.
  - **T-03 (`Finding 15`, `LookForUpgrade` — `240s` wait & queued vs sent-but-unconfirmed lifecycle):** Distinguishes queued (`Executed == 0`, scheduler-retried via `PostCommandDisk()` → `CompleteConfigureCommand` emits Kafka) from sent-but-unconfirmed (`Executed != 0`, `240s` expiry stays `Status = "pending"`, no auto-redispatch until `4h` expiry). Tests replies `<120s`, `130s`, around `240s`, completion-vs-`240s`-expiry race, `DeviceIsAlreadyBusy` release at `240s`, late RPC reply ignored after `240s`, `LookForUpgrade` re-push after `240s` emitting Kafka `"success"` for `configurationUUID`, no false `"success"` from send/expiry/`L-02` promotion, and no mutation of newer configs (`ResolveConfigureAcknowledgement` CAS).
  - **T-04 (`Finding 2`, `Finding 12`, `F14` — Fail-closed PK correlation, lock ordering & identity validation):** Verifies `CompleteConfigureCommand()` keeps `LocalMutex_` and `OutStandingRequests_` held across `GetCommand(Command.UUID, Cmd)`, `CompleteConfigureRecord()`, and `ResolveConfigureAcknowledgement()`, then erases the entry and unlocks `LocalMutex_` before Kafka construction/publish and outer waiter notification (**no** `UncompressedDetails` in `CommandInfo`, **no** `Devices.pendingUUID`/`Devices.Configuration` fallback) across sync `WaitForCommand()`, `PostCommandDisk()`, `LookForUpgrade()`, and `compress_cmd=true`; fails closed (no Kafka emit) when `CommandList` row is missing/ambiguous; attributes late replies for `A` only to `A`; preserves unrelated command workflows.
  - **T-05 (`MDU → OWPROV → OWGW` contract, decoupled PPSK, operational alerts, deferred recovery & precedence — `Finding 23`, `#52`):** Verifies `OWPROV SDK_gw.cpp` (`>240s` timeout) maps `Status` + `ErrorCode` truthfully (`HTTP 200` + `ErrorCode == 2` or `Status == "failed"` → `failed`), MDU creates otherwise-authorized PPSK without blocking on `pending`, `timedout`, `error == 2` rejection (before or after PPSK), `error == 1`, or invalid confirmation (preserving occupancy/entitlement/isolation/revocation fences and never marking unconfirmed/rejected policies `"applied"`), stores a canonical `Property / Venue / Device` operational alert with `rejected`/`errorText`/correlation history, applies `(serialNumber, configurationUUID)` precedence (`CMD-B` `"success"` never downgraded by late `CMD-A` `"timedout"`; `"timedout"` then `"success"` promotes to `"applied"`; older UUIDs ignored), resolves active alerts on verified current `"success"`, keeps automated REST recovery and automated OWPROV redeployment deferred (manual recovery creates no duplicate PPSK/charge), and handles HTTP-vs-Kafka order idempotently.
  - **T-06 (`Finding 10`, `A-02` — Kafka compatibility, rolling upgrades & replay):** Covers old producer/new consumer (OWLS handles status-less legacy messages; MDU rejects them as confirmation), consumer-first feature gate before enabling non-success events, mixed rolling-upgrade versions, replay deduplication (`eventId`), out-of-order protection (`1001` `"success"` after `1002` `"failed"`), AP/switch/OWLS compatibility, and no leaked secrets.

---

## 6. Out-of-scope legacy OWGW behavior (unchanged)

The legacy OWGW components below are intentionally left untouched; this specification covers only MDU integration into the existing workflow (no broader OWGW refactoring or follow-up tickets are implied):

| ID | Legacy Area (Out of Scope) | Existing Behavior Preserved Untouched |
| :--- | :--- | :--- |
| **L-01** | `uuid` allocation (`SetPendingDeviceConfiguration`, `RESTAPI_device_handler`) | Wall-clock `time(nullptr)` / `Utils::Now()` allocation retained (`MDU-GW-02`, `AC-GW-07`). |
| **L-02** | `Configure()` / `WaitForCommand()` promotion & `Devices` rollback | Existing `QueueConfigureCommand()`, `StartConfigureDispatch()`, `MarkConfigureSent()`, and `ResolveConfigureAcknowledgement()` (`pendingConfigurationCmd` CAS) are preserved untouched; `240s` configure wait expiry keeps `Status='pending'` and nonzero `Executed` (not auto-redispatched, `Finding 15`) without promoting `Devices`. |
| **L-03** | `CommandManager` scheduler, `RemoveOldCommands`, and mutex locking | Existing `30s` scheduler (`Executed=0` eligibility), `120s` retry interval, `4h` command expiry, `10m` janitor, `RemoveOldCommands()`, `GetReadyToExecuteCommands()`, `StorageArchiver`, and non-`configure` command behavior retained **100% untouched** (`MDU-GW-06`, `07`, `Finding 15`); `CommandManager::run()` holds `LocalMutex_` through `CompleteConfigureRecord()` + `ResolveConfigureAcknowledgement()` and unlocks before Kafka publish, while `onJanitorTimer()` unlocks before `SetCommandTimedOut()`. |
| **L-04** | `AP_LookForUpgrade` & `AP_Process_state` sync paths | Existing `LookForUpgrade` and `Process_state` behavior retained untouched (`MDU-GW-02`, `06`, `08`); `LookForUpgrade` re-pushes (`PostCommand`) naturally pass through `CompleteConfigureCommand()` to emit correlated Kafka outcomes from `Cmd.Details`. |
| **L-05** | Existing `Devices` & `CommandList` schema and command APIs | Existing `Devices` and `CommandList` tables, primary keys, indexes, retention, and legacy REST APIs (`GET /command/{commandUUID}`, `GET /commands`) retained **100% unchanged** (zero DB schema migrations). |
| **L-06** | `POST /configure` wire format & OWPROV `SDK_gw.cpp` timeouts/parsing | Existing `POST /configure` wire request/response retained untouched; caller/proxy timeout compatibility (`OWPROV SDK_gw.cpp` `60s` → `>240s`, `userportal` `90s`, reverse proxies/LBs, OWGW HTTP worker pools) and `OWPROV` `Status` + `ErrorCode` inspection must be aligned per §3 & `Finding 15`. |

---

## 7. Review decisions log

| ID | Review Finding / Decision | Overlap | Decision | Resolution / Spec Impact |
| :--- | :--- | :--- | :--- | :--- |
| **RF-01** | Timeout vs. confirmed failure | Finding 15 | Keep Legacy Lifecycle (`240s`) | Keep legacy `WaitForCommand()`/`Configure()` lifecycle (`L-02`, `240s` wait); emit `"timedout"` only on `4h`/`10m` timeout transitions (§4). |
| **RF-04** | Duplicate timeouts & Kafka reliability | RF-01 | Address Now (Targeted) | Guard transactional `SELECT` (`Command='configure'`) + `UPDATE` in `RemoveTimedOutCommands()`, `RemovedExpiredCommands()`, and `SetCommandTimedOut()` with `AND Status IN ('pending', 'executed', 'executing')` (`Completed` stays `0`, prevents 30s repeats). `KafkaManager` stays best-effort + MDU dedup (§4). |
| **RF-05 / GW-86-02 / Finding 4** | Error codes & missing `status.error` falsely confirming success | Finding 12 | Address Now (`error == 0/1` + canonical failure) | Single canonical predicate in `ConfigureOutcomeEvaluator`: require explicit integer `result.status.error == 0` or `1` (`allow_error1_success=true` default on non-strict/async; `?strict=true` emits `"failed"`), handle top-level JSON-RPC `error`, and fail closed on `>= 2` or missing/malformed `status.error` (§4, `T-01`/`T-02`). |
| **RF-09 / Finding 10** | Kafka backward compatibility, rolling upgrades & `#74` alignment | A-02 | Address Now (Extend `unit.configuration_change`) | Extend `unit.configuration_change` (instead of separate `#74` stream) with `commandUUID`, `configurationUUID`, `eventId`, `status`, `errorCode`, `errorText` (no `rejected[]`); status-less legacy replay safety; `emit_non_success=true` default (configurable `false` during consumer rollout, §4, `T-06`). |
| **RF-10** | Oversized config (`configurationTooBig`) | RF-04 | Clarify Spec | On `> 250 KB` `"success"`, retain correlation fields + `configuration: "{}"`, `configurationTooBig: true` (§4, `T-01`). |
| **Finding 2** | Unsafe `Devices.pendingUUID` fallback & RAM payload retention | L-03 | Address Now (Single-Owner PK Lookup) | Route all `configure` replies through `CommandManager::CompleteConfigureCommand()` using PK `GetCommand(Command.UUID, Cmd)` under `LocalMutex_` (no `UncompressedDetails` in `CommandInfo`, no `Devices.pendingUUID` fallback), unlocking before Kafka publish (`T-04`). |
| **Finding 12** | Validate device-returned `result.serial` and `result.uuid` | Finding 2, 4 | Address Now (No DB Change) | Require `result.serial` == normalized `Cmd.SerialNumber` and nonzero lossless `uint64` `result.uuid` == `Cmd.Details["uuid"]`; mismatch fails closed as `"failed"` without mutating newer `Devices` state (`#88`, `T-01`/`T-02`/`T-04`, `A-01`). |
| **Finding 15** | Increase synchronous `configure` RPC wait to `240s` | RF-01, L-02 | Address Now (`240s` wait) | Bump `configure` wait `120s` → `240s` (`DeviceIsAlreadyBusy` released on reply/`240s` expiry; `Executed != 0` stays `pending` without auto-redispatch); align `OWPROV`/`userportal`/proxy timeouts and worker pools (`T-03`, `T-05`, `A-03`). |
| **Finding 23** | Decouple PPSK creation from gateway outcomes; `error == 1`/`2` alerts; persist-before-publish | Finding 4, 15, Scope Alignment | Adopted (`#52` + OWGW Truthful) | OWGW/OWPROV keep `applied`/`pending`/`failed` truthful and persist outcomes **before** Kafka publish (`CompleteConfigureRecord`), omitting any emit at `240s` and attaching `errorCode` + sanitized `errorText` on `error == 1`/`>= 2`; MDU decouples authorized PPSK creation (`pending`/`timedout`/`failed`), stores canonical `Property/Venue/Device` alerts resolved on verified current `"success"`, and applies `(serialNumber, configurationUUID)` precedence (§3, §4, `T-01`/`T-02`/`T-05`). |
| **Scope Alignment (`#52`)** | Defer dedicated OWGW reconciliation API, missing-Kafka recovery & automated redeployment | Finding 23, A-02, A-03 | Address Now (Spec Alignment) | Aligned §1–§5 & §8 with `mango-mdu-service#52`: truthful OWGW HTTP, Kafka outcomes, and durable MDU alerts remain **in scope**; dedicated `/configuration-state` API, automated REST recovery for lost Kafka/`pending_sync`, and automated OWPROV redeployment are **deferred** (existing `GET /command/{commandUUID}`/`GET /commands` stay untouched per `L-05`; missing/ambiguous outcomes stay unconfirmed). |

---

## 8. External sign-off items (confirmed)

- [x] **OLG Firmware (`A-01`):** Confirmed `result.serial` and `result.uuid` (nonzero `uint64` matching submitted `uuid`) presence/encoding/semantics (`PROTOCOL.md:341-372`), `ErrorCode == 2` strictly on rejected/uncommitted configure, and `ErrorCode == 1` preserving committed MDU policy (`configure.kafka.allow_error1_success = true` on non-strict/async; `?strict=true` emits `"failed"`, with `errorCode: 1` + sanitized `errorText` emitted in both states), and post-reboot `uuid <= lastAppliedUuid` rejection.
- [x] **MDU, OWLS, Operator UI & Audited Subscribers (`A-02` / `Finding 10` / `Finding 23`):** Confirmed cross-service alignment of [`mango-mdu-service#52`](https://github.com/routerarchitects/mango-mdu-service/issues/52) (removing older explicit-failure PPSK-blocking text) and `MDU-PROV-15`/`AC-PROV-10` to decouple authorized PPSK from `pending`/`timedout`/`failed` while preserving occupancy/entitlement/isolation/revocation fences; confirmed `Property / Venue / Device` alert storage/resolution, unconfirmed status on missing/ambiguous outcomes (automated REST reconciliation/redeployment deferred per `#52`), extended `unit.configuration_change` schema + `(serialNumber, configurationUUID)` precedence + HTTP-vs-Kafka idempotency + WebSocket delivery to Operator UI (`#74`), OWLS ignoring `"failed"`/`"timedout"` while keeping status-less legacy replay, and consumer-first upgrade before enabling non-success events.
- [x] **Architecture / OWPROV / MDU (`A-03` / `Finding 15` / `Finding 23`):** Confirmed legacy OWGW behavior (`L-01`–`L-06`, existing `GET /command/{commandUUID}`/`GET /commands`) stays untouched with no new `/configuration-state` API added; confirmed `OWPROV SDK_gw.cpp` inspects `Status` + `ErrorCode` truthfully (`applied`/`pending`/`failed`) and raises client timeouts (`60,000 ms` → `>240s`, alongside `userportal` `90s`, proxies/LBs, and OWGW HTTP worker pools).
