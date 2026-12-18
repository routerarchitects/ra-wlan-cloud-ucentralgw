<!--
SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
Copyright (c) 2025 Infernet Systems Pvt Ltd
Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
-->

# Report upgrade acknowledgement timeouts in the command response

For [online-only firmware upgrades](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/issues/89), the gateway returns HTTP 200 with `status: "timedout"`, `errorCode: 0`, the command `UUID`, and `executed > 0` when it sends the command and the device acknowledgement window expires. The device may already be applying firmware, so Mango FMS uses this response to track the upgrade as in flight and verify the firmware on reconnect. Returning HTTP 504 would require Mango FMS to distinguish this known dispatch from infrastructure timeouts before applying its retry policy.
