<!--
SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
Copyright (c) 2025 Infernet Systems Pvt Ltd
Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
-->

# Limit online-only firmware upgrades to direct WebSocket

[Issue #89](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/issues/89) supports online-only firmware upgrades over direct WebSocket. The Kafka-backed Cloud Gateway can enqueue upgrades for disconnected devices, and its enqueue response confirms only that the queue accepted the command. Supporting online-only upgrades over Kafka requires the Cloud Gateway to enforce immediate dispatch and tell uCentral Gateway whether it sent the command when the device never replies.
