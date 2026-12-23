/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
//
//	License type: BSD 3-Clause License
//	License copy: https://github.com/Telecominfraproject/wlan-cloud-ucentralgw/blob/master/LICENSE
//
//	Created by Stephane Bourque on 2021-03-04.
//	Arilia Wireless Inc.
//

#include "RESTAPI_command.h"

#include "CommandManager.h"
#include "StorageService.h"
#include "framework/ow_constants.h"

namespace OpenWifi {
	void RESTAPI_command::DoGet() {
		auto CommandUUID = GetBinding(RESTAPI::Protocol::COMMANDUUID, "");
		if (!Utils::ValidUUID(CommandUUID)) {
			return NotFound();
		}

		GWObjects::CommandDetails Command;
		if (StorageService()->GetCommand(CommandUUID, Command)) {
			return Object(Command);
		}
		return NotFound();
	}

	void RESTAPI_command::DoDelete() {
		auto CommandUUID = GetBinding(RESTAPI::Protocol::COMMANDUUID, "");
		if (CommandUUID.empty()) {
			return BadRequest(RESTAPI::Errors::MissingUUID);
		}

		if (!Utils::ValidUUID(CommandUUID)) {
			return NotFound();
		}

		GWObjects::CommandDetails C;
		if (!StorageService()->GetCommand(CommandUUID, C)) {
			return NotFound();
		}

		if (C.Command == uCentralProtocol::CONFIGURE) {
			std::string BusyUUID;
			auto BusyCommand = APCommands::Commands::unknown;
			auto Reservation = CommandManager()->ReserveCommand(
				C.SerialNumber, CommandUUID, APCommands::Commands::configure, BusyUUID, BusyCommand);
			if (!Reservation) {
				return BadRequest(RESTAPI::Errors::DeviceIsAlreadyBusy);
			}
			if (StorageService()->DeleteCommand(C) == Storage::CommandDeletion::Deleted) {
				return OK();
			}
			return InternalError(RESTAPI::Errors::NoRecordsDeleted);
		}
		const bool Upgrade = C.Command == uCentralProtocol::UPGRADE;
		if (!Upgrade) {
			CommandManager()->RemoveCommand(CommandUUID);
		}
		const auto Result = StorageService()->DeleteCommand(C);
		if (Result == Storage::CommandDeletion::Protected) {
			return BadRequest(RESTAPI::Errors::DeviceIsAlreadyBusy,
							  "UUID=" + CommandUUID + " Command=" + C.Command);
		}
		if (Result == Storage::CommandDeletion::Deleted) {
			if (Upgrade) {
				CommandManager()->RemoveCommand(CommandUUID);
			}
			return OK();
		}
		return InternalError(RESTAPI::Errors::NoRecordsDeleted);
	}
} // namespace OpenWifi
