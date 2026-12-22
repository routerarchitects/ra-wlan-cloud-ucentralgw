/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
#include "AP_Connection.h"
#include "ConfigurationCache.h"
#include "UI_GW_WebSocketNotifications.h"
#include "CommandManager.h"
#include "StorageService.h"
#include "CentralConfig.h"
#include "framework/MicroServiceFuncs.h"
#include "framework/ow_constants.h"
#include <fmt/format.h>
#include <Poco/JSON/Parser.h>

namespace OpenWifi {
	bool AP_Connection::LookForUpgrade(Poco::Data::Session &Session, const uint64_t UUID, uint64_t &UpgradedUUID) {
		UpgradedUUID = UUID;

		//	A UUID of zero means ignore updates for that connection.
		if (UUID == 0)
			return false;

		uint64_t GoodConfig = GetCurrentConfigurationID(SerialNumberInt_);
		if (GoodConfig && (GoodConfig == UUID || GoodConfig == State_.PendingUUID)) {
			State_.PendingUUID = 0;
			return false;
		}

		GWObjects::Device D;
		if (!StorageService()->GetDevice(Session,SerialNumber_, D)) {
			return false;
		}

		if(State_.PendingUUID!=0 && UUID==State_.PendingUUID) {
			//	so we sent an upgrade to a device, and now it is completing now...
			StorageService()->CompleteDeviceConfigurationChange(Session, SerialNumber_);
			State_.PendingUUID = 0;
			return true;
		}

		// dont upgrade a switch if it does not have a real config. Config will always be more than 20 characters
		if (D.DeviceType==Platforms::SWITCH && D.Configuration.size()<20) {
			return false;
		}

		Config::Config Cfg(D.Configuration);
		//	if this is a broken device (UUID==0) just fix it
		auto StoredConfigurationUUID = Cfg.UUID();
		if(D.UUID==0) {
			D.UUID = StoredConfigurationUUID;
		}


		if (D.UUID == UUID) {
			State_.PendingUUID = D.pendingUUID = 0;
			D.pendingConfiguration.clear();
			D.pendingConfigurationCmd.clear();
			StorageService()->UpdateDevice(Session, D);
			SetCurrentConfigurationID(SerialNumberInt_, UUID);
//			std::cout << __LINE__ << ": " << SerialNumber_ << "  GoodConfig: " << GoodConfig << "   UUID:" << UUID << "  Pending:" << State_.PendingUUID << std::endl;
			return false;
		}

		GWObjects::CommandDetails Cmd;
		Cmd.UUID = MicroServiceCreateUUID();
		std::string BusyUUID;
		auto BusyCommand = APCommands::Commands::unknown;
		auto Reservation = CommandManager()->ReserveCommand(
			SerialNumber_, Cmd.UUID, APCommands::Commands::configure, BusyUUID, BusyCommand);
		if (!Reservation) {
			return false;
		}

		if (UUID > D.UUID) {
			//	so we have a problem, the device has a newer config than we have. So we need to
			// 	make sure our config 	is newer.
			D.UUID = UUID + 2;
//			std::cout << __LINE__ << ": " << SerialNumber_  << "  GoodConfig: " << GoodConfig << "   UUID:" << UUID << "  Pending:" << State_.PendingUUID << std::endl;
		}

		Cfg.SetUUID(D.UUID);
		D.Configuration = Cfg.get();
		D.pendingUUID = D.UUID;

		Cmd.SerialNumber = SerialNumber_;
		Cmd.SubmittedBy = uCentralProtocol::SUBMITTED_BY_SYSTEM;
		Cmd.Status = uCentralProtocol::PENDING;
		Cmd.Command = uCentralProtocol::CONFIGURE;
		Poco::JSON::Parser P;
		auto ParsedConfig = P.parse(D.Configuration).extract<Poco::JSON::Object::Ptr>();
		Poco::JSON::Object Params;
		Params.set(uCentralProtocol::SERIAL, SerialNumber_);
		Params.set(uCentralProtocol::UUID, D.UUID);
		Params.set(uCentralProtocol::WHEN, 0);
		Params.set(uCentralProtocol::CONFIG, ParsedConfig);

		std::ostringstream O;
		Poco::JSON::Stringifier::stringify(Params, O);
		Cmd.Details = O.str();
		poco_information(Logger_,
						 fmt::format("CFG-UPGRADE({}): Current ID: {}, newer configuration {}.",
									 CId_, UUID, D.UUID));
		bool Sent;

		if (!StorageService()->AddCommand(SerialNumber_, Cmd, Storage::CommandExecutionType::COMMAND_EXECUTED)) {
			return false;
		}
		if (!StorageService()->UpdateDevice(Session, D)) {
			StorageService()->DeleteCommand(Cmd.UUID);
			return false;
		}

		State_.PendingUUID = D.UUID;
		CommandManager()->PostCommand(
			CommandManager()->Next_RPC_ID(), APCommands::Commands::configure,
			SerialNumber_, Cmd.Command, Params, Cmd.UUID, Sent, false, false);
		if (!Sent) {
			return false;
		}

		UpgradedUUID = D.UUID;
		GWWebSocketNotifications::SingleDeviceConfigurationChange_t Notification;
		Notification.content.serialNumber = D.SerialNumber;
		Notification.content.oldUUID = UUID;
		Notification.content.newUUID = UpgradedUUID;
		GWWebSocketNotifications::DeviceConfigurationChange(Notification);

//		std::cout << __LINE__ << ": " << SerialNumber_ << "  GoodConfig: " << GoodConfig << "   UUID:" << UUID <<
//			"  Pending:" << State_.PendingUUID << "  Upgraded:" << UpgradedUUID << std::endl;

		return true;
	}

}
