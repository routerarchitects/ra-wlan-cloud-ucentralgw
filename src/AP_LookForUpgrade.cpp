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
#include <Poco/Data/Transaction.h>

namespace OpenWifi {
	namespace {
		bool HasPendingConfiguration(const GWObjects::Device &Device) {
			return !Device.pendingConfiguration.empty() || !Device.pendingConfigurationCmd.empty();
		}

		bool CanReconcileConfiguration(const GWObjects::Device &Device) {
			// A switch without a real configuration cannot be reconciled.
			return Device.DeviceType != Platforms::SWITCH || Device.Configuration.size() >= 20;
		}

		std::uint64_t ConfigurationUUID(const GWObjects::Device &Device) {
			return Device.UUID ? Device.UUID : Config::Config(Device.Configuration).UUID();
		}
	}

	bool AP_Connection::LookForUpgrade(Poco::Data::Session &Session, const uint64_t UUID, uint64_t &UpgradedUUID) {
		UpgradedUUID = UUID;

		// An AP reporting a zero UUID opts out of configuration updates.
		if (UUID == 0) {
			return false;
		}

		const auto CachedUUID = GetCurrentConfigurationID(SerialNumberInt_);
		if (!PendingConfigurationCheck_ && CachedUUID && (CachedUUID == UUID || CachedUUID == State_.PendingUUID)) {
			State_.PendingUUID = 0;
			return false;
		}

		auto Storage = StorageService();
		GWObjects::Device Device;
		if (!Storage->GetDevice(Session, SerialNumber_, Device)) {
			return false;
		}

		PendingConfigurationCheck_ = HasPendingConfiguration(Device);
		if (UUID == State_.PendingUUID && !PendingConfigurationCheck_) {
			if (Device.pendingUUID == UUID) {
				Storage->CompleteDeviceConfigurationChange(Session, SerialNumber_);
			}
			State_.PendingUUID = 0;
			return true;
		}

		const auto ClearMatchingConfiguration = [&] {
			if (!HasPendingConfiguration(Device) && Storage->ClearPendingAutomaticConfiguration(Session, Device)) {
				State_.PendingUUID = 0;
				SetCurrentConfigurationID(SerialNumberInt_, UUID);
			}
		};

		if (!CanReconcileConfiguration(Device)) {
			return false;
		}
		if (!HasPendingConfiguration(Device) && ConfigurationUUID(Device) == UUID) {
			ClearMatchingConfiguration();
			return false;
		}

		poco_debug(Logger_, fmt::format("CFG-RECONCILE({}): Reported UUID {} needs reconciliation.", CId_, UUID));
		GWObjects::CommandDetails Command;
		Command.UUID = MicroServiceCreateUUID();
		std::string BusyUUID;
		auto BusyCommand = APCommands::Commands::unknown;
		auto Reservation = CommandManager()->ReserveCommand(
			SerialNumber_, Command.UUID, APCommands::Commands::configure, BusyUUID, BusyCommand);
		if (!Reservation) {
			return false;
		}

		Poco::JSON::Object Params;
		std::uint64_t TargetUUID;
		try {
			Poco::Data::Transaction Transaction(Session);
			if (!Storage->GetDevice(Session, SerialNumber_, Device) || !CanReconcileConfiguration(Device)) {
				return false;
			}
			PendingConfigurationCheck_ = HasPendingConfiguration(Device);
			if (PendingConfigurationCheck_ &&
				!Storage->ReconcilePendingConfiguration(Session, Device, UUID, CommandManager()->CommandTimeout())) {
				Transaction.commit();
				return false;
			}

			const auto CurrentUUID = ConfigurationUUID(Device);
			if (CurrentUUID == UUID) {
				Transaction.commit();
				PendingConfigurationCheck_ = false;
				ClearMatchingConfiguration();
				return false;
			}

			// A replacement must have a higher UUID than the AP's current configuration.
			TargetUUID = UUID > CurrentUUID ? UUID + 2 : CurrentUUID;
			auto Configuration = Config::Config(Device.Configuration).to_json();
			Configuration->set(uCentralProtocol::UUID, TargetUUID);
			std::ostringstream SerializedConfiguration;
			Poco::JSON::Stringifier::condense(Configuration, SerializedConfiguration);
			auto ConfigurationText = SerializedConfiguration.str();

			Params.set(uCentralProtocol::SERIAL, SerialNumber_);
			Params.set(uCentralProtocol::UUID, TargetUUID);
			Params.set(uCentralProtocol::WHEN, 0);
			Params.set(uCentralProtocol::CONFIG, Configuration);

			std::ostringstream SerializedParams;
			Poco::JSON::Stringifier::stringify(Params, SerializedParams);
			Command.SerialNumber = SerialNumber_;
			Command.SubmittedBy = uCentralProtocol::SUBMITTED_BY_SYSTEM;
			Command.Command = uCentralProtocol::CONFIGURE;
			Command.Details = SerializedParams.str();
			if (!Storage->SaveAutomaticConfigure(Session, Device, TargetUUID, ConfigurationText, Command)) {
				return false;
			}
			Transaction.commit();
		} catch (const Poco::Exception &E) {
			Logger_.log(E);
			return false;
		}

		poco_information(Logger_, fmt::format("CFG-UPGRADE({}): Current ID: {}, newer configuration {}.",
											   CId_, UUID, TargetUUID));
		PendingConfigurationCheck_ = false;
		State_.PendingUUID = TargetUUID;
		bool Sent;
		CommandManager()->PostCommand(CommandManager()->Next_RPC_ID(), APCommands::Commands::configure,
									  SerialNumber_, Command.Command, Params, Command.UUID, Sent, false, false);
		if (!Sent) {
			return false;
		}

		UpgradedUUID = TargetUUID;
		GWWebSocketNotifications::SingleDeviceConfigurationChange_t Notification;
		Notification.content.serialNumber = Device.SerialNumber;
		Notification.content.oldUUID = UUID;
		Notification.content.newUUID = UpgradedUUID;
		GWWebSocketNotifications::DeviceConfigurationChange(Notification);
		return true;
	}
} // namespace OpenWifi
