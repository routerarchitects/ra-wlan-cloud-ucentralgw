/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
//
// Created by stephane bourque on 2022-07-26.
//

#include "AP_Connection.h"
#include "AP_ServerProvider.h"
#include "AP_WS_Server.h"
#include "CentralConfig.h"
#include "Daemon.h"
#include "FindCountry.h"
#include "StorageService.h"

#include "CommandManager.h"

#include "framework/KafkaManager.h"
#include "framework/utils.h"

#include "firmware_revision_cache.h"

#include "UI_GW_WebSocketNotifications.h"
#include <GWKafkaEvents.h>

namespace OpenWifi {

	[[maybe_unused]] static void SendKafkaFirmwareUpdate(const std::string &SerialNumber,
														 const std::string &OldFirmware,
														 const std::string &NewFirmware) {
		if (KafkaManager()->Enabled()) {
			Poco::JSON::Object EventDetails;
			EventDetails.set("oldFirmware", OldFirmware);
			EventDetails.set("newFirmware", NewFirmware);
			Poco::JSON::Object Event;
			Event.set("type", "device.firmware_change");
			Event.set("timestamp", Utils::Now());
			Event.set("payload", EventDetails);
			KafkaManager()->PostMessage(KafkaTopics::DEVICE_EVENT_QUEUE, SerialNumber, Event);
		}
	}

	[[maybe_unused]] static void SendKafkaDeviceNotProvisioned(	const std::string &SerialNumber,
														 		const std::string &Firmware,
															   	const std::string &DeviceType,
															   	const std::string &IP) {
		if (KafkaManager()->Enabled()) {
			Poco::JSON::Object EventDetails;
			EventDetails.set("firmware", Firmware);
			EventDetails.set("deviceType", DeviceType);
			EventDetails.set("IP", IP);
			Poco::JSON::Object Event;
			Event.set("type", "device.not_provisioned");
			Event.set("timestamp", Utils::Now());
			Event.set("payload", EventDetails);
			KafkaManager()->PostMessage(KafkaTopics::DEVICE_EVENT_QUEUE, SerialNumber, Event);
		}
	}

	void AP_Connection::Process_connect(Poco::JSON::Object::Ptr ParamsObj,
										 const std::string &Serial) {
		if (ParamsObj->has(uCentralProtocol::UUID) && ParamsObj->has(uCentralProtocol::FIRMWARE) &&
			ParamsObj->has(uCentralProtocol::CAPABILITIES)) {
			uint64_t UUID = ParamsObj->get(uCentralProtocol::UUID);
			auto Firmware = ParamsObj->get(uCentralProtocol::FIRMWARE).toString();
			auto Capabilities = ParamsObj->getObject(uCentralProtocol::CAPABILITIES);
			if (!Capabilities) return EndConnection();

			std::string DevicePassword;
			if(ParamsObj->has("password")) {
				DevicePassword = ParamsObj->get("password").toString();
			}

			// The active device-map key is immutable for the lifetime of a session.
			if (DeviceSessionStarted_ && Serial != SerialNumber_) {
				poco_warning(Logger_, fmt::format(
					"CONNECT({}): Session={} identity change rejected. Existing={} Requested={}",
					CId_, State_.sessionId, SerialNumber_, Serial));
				return EndConnection();
			}

			// Apply the existing certificate policy before StartSession can retire
			// another AP. Preserve the simulator and configured mismatch exceptions.
			if (State_.VerifiedCertificate == GWObjects::NO_CERTIFICATE) {
				return EndConnection();
			}
			if (State_.VerifiedCertificate != GWObjects::SIMULATED) {
				if (Utils::SerialNumberMatch(CN_, Serial, (int)GetAPServer()->MismatchDepth()) ||
					GetAPServer()->IsSimSerialNumber(CN_)) {
					State_.VerifiedCertificate = GWObjects::VERIFIED;
				} else {
					State_.VerifiedCertificate = GWObjects::MISMATCH_SERIAL;
					if (!GetAPServer()->AllowSerialNumberMismatch()) {
						poco_information(Logger_, fmt::format(
							"CONNECT({}): Serial number mismatch disallowed. "
							"Device rejected. CN={} Serial={} Session={}",
							CId_, CN_, Serial, State_.sessionId));
						return EndConnection();
					}
				}
			}

			if (!DeviceSessionStarted_) {
				SerialNumber_ = Serial;
				SerialNumberInt_ = Utils::SerialNumberToInt(SerialNumber_);
			}

			Config::Capabilities Caps(Capabilities);

			Compatible_ = Caps.Compatible();

			State_.UUID = UUID;
			State_.Firmware = Firmware;
			State_.PendingUUID = 0;
			State_.Address = Address_;
			CId_ = SerialNumber_ + "@" + CId_;

			auto Platform = Poco::toLower(Caps.Platform());

			if(ParamsObj->has("reason")) {
				State_.connectReason = ParamsObj->get("reason").toString();
			}

			auto IP = PeerAddress_.toString();
			if (IP.substr(0, 7) == "::ffff:") {
				IP = IP.substr(7);
			}

			bool RestrictedDevice = false;
			if (Capabilities->has("restrictions")) {
				RestrictedDevice = true;
				Poco::JSON::Object::Ptr RestrictionObject = Capabilities->getObject("restrictions");
				Restrictions_.from_json(RestrictionObject);
			}

			if (Capabilities->has("developer") && !Capabilities->isNull("developer")) {
				Restrictions_.developer = Capabilities->getValue<bool>("developer");
			}

			if(Capabilities->has("secure-rtty")) {
				RTTYMustBeSecure_ = Capabilities->getValue<bool>("secure-rtty");
			}

			if (Capabilities->has("country") && !Capabilities->isNull("country")) {
				State_.locale = Capabilities->get("country").toString();
			} else {
				State_.locale = "";
			}
			const bool wasConnected = State_.Connected;
			GWObjects::Device DeviceInfo;
			std::unique_lock DbSessionLock(DbSession_->Mutex());
			const bool DeviceExists = StorageService()->GetDevice(DbSession_->Session(), SerialNumber_, DeviceInfo);
			const bool AutoProvisioning = Daemon()->AutoProvisioning();
			if (!AutoProvisioning && !DeviceExists) {
				DbSessionLock.unlock();
				SendKafkaDeviceNotProvisioned(SerialNumber_, Firmware, Compatible_, CId_);
				poco_warning(Logger(),fmt::format("Device {} is a {} from {} and cannot be provisioned.",SerialNumber_,Compatible_, CId_));
				return EndConnection();
			}

			// Do not retire a working session for a candidate that still needs a firmware upgrade.
			GWObjects::DefaultFirmware MinimumFirmware;
			if (AutoProvisioning && !DeviceExists &&
				FirmwareRevisionCache()->DeviceMustUpgrade(Compatible_, Firmware, MinimumFirmware)) {
				DbSessionLock.unlock();
				Poco::JSON::Object	UpgradeCommand, Params;
				UpgradeCommand.set(uCentralProtocol::JSONRPC,uCentralProtocol::JSONRPC_VERSION);
				UpgradeCommand.set(uCentralProtocol::METHOD,uCentralProtocol::UPGRADE);
				Params.set(uCentralProtocol::SERIALNUMBER, SerialNumber_);
				Params.set(uCentralProtocol::WHEN, 0);
				Params.set(uCentralProtocol::URI, MinimumFirmware.uri);
				Params.set(uCentralProtocol::KEEP_REDIRECTOR,1);
				UpgradeCommand.set(uCentralProtocol::PARAMS, Params);
				UpgradeCommand.set(uCentralProtocol::ID, 1);

				std::ostringstream Command;
				UpgradeCommand.stringify(Command);
				if(Send(Command.str())) {
					poco_information(
						Logger(),
						fmt::format(
							"Forcing device {} to upgrade to {} before connection is allowed.",
							SerialNumber_, MinimumFirmware.revision));
				} else {
					poco_error(
						Logger(),
						fmt::format(
							"Could not force device {} to upgrade to {} before connection is allowed.",
							SerialNumber_, MinimumFirmware.revision));
				}
				return;
			}

			// All non-destructive checks precede promotion. Old-session teardown may
			// access storage, so do not hold the shared DB-session mutex across it.
			DbSessionLock.unlock();
			bool ReplacedSession = false;
			if (!GetAPServer()->StartSession(State_.sessionId, SerialNumberInt_, DeviceExists, &ReplacedSession))
				return EndConnection();
			CommandManager()->ClearQueue(SerialNumberInt_);
			DbSessionLock.lock();
			// Old-session teardown can persist last contact. Refresh only on replacement.
			if (ReplacedSession && !StorageService()->GetDevice(DbSession_->Session(), SerialNumber_, DeviceInfo)) {
				DbSessionLock.unlock();
				return EndConnection();
			}
			if (AutoProvisioning && !DeviceExists) {
				StorageService()->CreateDefaultDevice( DbSession_->Session(),
					SerialNumber_, Caps, Firmware, PeerAddress_,
					State_.VerifiedCertificate == GWObjects::SIMULATED, InfraGroupId_,State_.Address,
					State_.locale);
			} else if (DeviceExists) {
				StorageService()->UpdateDeviceCapabilities(DbSession_->Session(), SerialNumber_, Caps);
				int Updated{0};
				if (!Firmware.empty()) {
					if (Firmware != DeviceInfo.Firmware) {
						DeviceFirmwareChangeKafkaEvent KEvent(SerialNumberInt_, Utils::Now(),
															  DeviceInfo.Firmware, Firmware);
						DeviceInfo.Firmware = Firmware;
						DeviceInfo.LastFWUpdate = Utils::Now();
						++Updated;

						GWWebSocketNotifications::SingleDeviceFirmwareChange_t Notification;
						Notification.content.serialNumber = SerialNumber_;
						Notification.content.newFirmware = Firmware;
						GWWebSocketNotifications::DeviceFirmwareUpdated(Notification);
					} else if (DeviceInfo.LastFWUpdate == 0) {
						DeviceInfo.LastFWUpdate = Utils::Now();
						++Updated;
					}
				}

				if (ParamsObj->has("reason") && DeviceInfo.connectReason != State_.connectReason) {
					DeviceInfo.connectReason = State_.connectReason;
					++Updated;
				}

				if (DeviceInfo.infraGroupId != InfraGroupId_) {
					DeviceInfo.infraGroupId = InfraGroupId_;
					++Updated;
				}
				if (DeviceInfo.ipAddress != State_.Address) {
					DeviceInfo.ipAddress = State_.Address;
					++Updated;
				}

				if (DeviceInfo.DevicePassword != DevicePassword) {
					const auto effectivePassword = DevicePassword.empty() ? "openwifi" : DevicePassword;
					if (DeviceInfo.DevicePassword != effectivePassword) {
						DeviceInfo.DevicePassword = effectivePassword;
						++Updated;
					}
				}

				if (DeviceInfo.lastRecordedContact==0) {
					DeviceInfo.lastRecordedContact = Utils::Now();
					++Updated;
				}

				if (DeviceInfo.simulated && (State_.VerifiedCertificate!=GWObjects::SIMULATED)) {
					DeviceInfo.simulated = false;
					++Updated;
				}

				if (!DeviceInfo.simulated && (State_.VerifiedCertificate==GWObjects::SIMULATED)) {
					DeviceInfo.simulated = true;
					++Updated;
				}

				if (DeviceInfo.locale != State_.locale) {
					DeviceInfo.locale = State_.locale;
					++Updated;
				}

				if (Compatible_ != DeviceInfo.Compatible) {
					DeviceInfo.Compatible = Compatible_;
					++Updated;
				}

				if (Platform != DeviceInfo.DeviceType) {
					DeviceInfo.DeviceType = Platform;
					++Updated;
				}

				if (RestrictedDevice != DeviceInfo.restrictedDevice) {
					DeviceInfo.restrictedDevice = RestrictedDevice;
					++Updated;
				}

				if (Restrictions_ != DeviceInfo.restrictionDetails) {
					DeviceInfo.restrictionDetails = Restrictions_;
					++Updated;
				}

				if(DeviceInfo.certificateExpiryDate!=State_.certificateExpiryDate) {
					DeviceInfo.certificateExpiryDate = State_.certificateExpiryDate;
					++Updated;
				}

				if (Updated) {
					StorageService()->UpdateDevice(DbSession_->Session(), DeviceInfo);
				}
			}

			if(!Simulated_) {
				uint64_t UpgradedUUID = 0;
				if (LookForUpgrade(DbSession_->Session(), UUID, UpgradedUUID)) {
					State_.UUID = UpgradedUUID;
				}
			}

			State_.Compatible = Compatible_;
			ConnectionCompletionTime_ =
				std::chrono::high_resolution_clock::now() - ConnectionStart_;
			State_.connectionCompletionTime = ConnectionCompletionTime_.count();

			if (State_.VerifiedCertificate == GWObjects::VERIFIED) {
				poco_debug(Logger_, fmt::format(
					"CONNECT({}): Fully validated and authenticated device. Session={} "
					"ConnectionCompletion Time={} firmware={} config_uuid={} compatible={}",
					CId_, State_.sessionId, State_.connectionCompletionTime,
					State_.Firmware, State_.UUID, Compatible_));
			} else if (State_.VerifiedCertificate == GWObjects::MISMATCH_SERIAL) {
				poco_information(Logger_, fmt::format(
					"CONNECT({}): Serial number mismatch allowed. CN={} "
					"Serial={} Session={} ConnectionCompletion Time={}",
					CId_, CN_, SerialNumber_, State_.sessionId, State_.connectionCompletionTime));
			} else {
				poco_debug(Logger_, fmt::format(
					"CONNECT({}): Simulator device. Session={} ConnectionCompletion Time={}",
					CId_, State_.sessionId, State_.connectionCompletionTime));
			}

			State_.Connected = true;
			if (!wasConnected) {
				StorageService()->MarkDeviceModified(DbSession_->Session(), SerialNumber_);
			}

			GWWebSocketNotifications::SingleDevice_t Notification;
			Notification.content.serialNumber = SerialNumber_;
			GWWebSocketNotifications::DeviceConnected(Notification);

			if (KafkaManager()->Enabled()) {
				ParamsObj->set(uCentralProtocol::CONNECTIONIP, CId_);
				ParamsObj->set("locale", State_.locale);
				ParamsObj->set(uCentralProtocol::TIMESTAMP, Utils::Now());
				ParamsObj->set(uCentralProtocol::UUID, uuid_);
				KafkaManager()->PostMessage(KafkaTopics::CONNECTION, SerialNumber_, *ParamsObj);
			}
		} else {
			poco_warning(
				Logger_,
				fmt::format("INVALID-PROTOCOL({}): Missing one of uuid, firmware, or capabilities",
							CId_));
			Errors_++;
		}
	}

} // namespace OpenWifi
