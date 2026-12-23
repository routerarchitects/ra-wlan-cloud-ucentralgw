/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
//
// Created by stephane bourque on 2021-06-28.
//
#include "RESTAPI_RPC.h"
#include <algorithm>
#include <chrono>
#include <future>
#include <iterator>

#include "AP_ServerProvider.h"
#include "CommandManager.h"
#include "ConfigureOutcomeEvaluator.h"
#include "ParseWifiScan.h"
#include "StorageService.h"
#include "framework/MicroServiceFuncs.h"
#include "framework/RESTAPI_Handler.h"
#include "framework/ow_constants.h"
#include "framework/utils.h"
#include <GWKafkaEvents.h>

namespace OpenWifi::RESTAPI_RPC {
	namespace {
		bool PersistCommandStatusAndRespond(GWObjects::CommandDetails &Cmd,
											Poco::Net::HTTPServerResponse &Response,
											RESTAPIHandler *Handler,
											OpenWifi::Storage::CommandExecutionType Status,
											[[maybe_unused]] Poco::Logger &Logger) {
			(void)Response;
			if (StorageService()->AddCommand(Cmd.SerialNumber, Cmd, Status)) {
				Poco::JSON::Object RetObj;
				Cmd.to_json(RetObj);
				if (Handler == nullptr) {
					return true;
				}
				Poco::Net::HTTPResponse::HTTPStatus cmd_status = Poco::Net::HTTPResponse::HTTP_OK;
				if (Cmd.ErrorCode > 0) {
					cmd_status = Poco::Net::HTTPResponse::HTTP_BAD_REQUEST;
					if (Cmd.Command == uCentralProtocol::CONFIGURE) {
						if (!Handler->GetBoolParameter("strict", false)) {
							cmd_status = Poco::Net::HTTPResponse::HTTP_OK;
						}
					}
				}
				Handler->ReturnObject(RetObj, cmd_status);
				return true;
			}
			if (Handler != nullptr)
				Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
			return false;
		}
	} // namespace

	void SetCommandStatus(GWObjects::CommandDetails &Cmd,
						  [[maybe_unused]] Poco::Net::HTTPServerRequest &Request,
						  Poco::Net::HTTPServerResponse &Response,
						  RESTAPIHandler *Handler, OpenWifi::Storage::CommandExecutionType Status,
						  Poco::Logger &Logger) {
		PersistCommandStatusAndRespond(Cmd, Response, Handler, Status, Logger);
	}

	void WaitForCommand(uint64_t RPCID, APCommands::Commands Command, bool RetryLater,
						GWObjects::CommandDetails &Cmd, Poco::JSON::Object &Params,
						Poco::Net::HTTPServerRequest &Request,
						Poco::Net::HTTPServerResponse &Response,
						std::chrono::milliseconds WaitTimeInMs, Poco::JSON::Object *ObjectToReturn,
						RESTAPIHandler *Handler, Poco::Logger &Logger, bool Deferred,
						bool *OutShouldRollback) {

		Logger.information(fmt::format("{},{}: New {} command. User={} Serial={} Details={}. ", Cmd.UUID,
									   RPCID, Cmd.Command, Cmd.SubmittedBy, Cmd.SerialNumber, Cmd.Details));
		Cmd.Submitted = Utils::Now();
		Cmd.Executed = 0;

		// 	if the command should be executed in the future, or if the device is not connected,
		// 	then we should just add the command to
		//	the DB and let it figure out when to deliver the command.
		auto SerialNumberInt = Utils::SerialNumberToInt(Cmd.SerialNumber);
		if (Cmd.RunAt || (!GetAPServer()->Connected(SerialNumberInt) && RetryLater)) {
			Logger.information(fmt::format(
				"{},{}: Command will be run in the future or when device is connected again.",
				Cmd.UUID, RPCID));
			SetCommandStatus(Cmd, Request, Response, Handler,
							 Storage::CommandExecutionType::COMMAND_PENDING, Logger);
			return;
		} else if ((!GetAPServer()->Connected(SerialNumberInt) && !RetryLater)) {
			Logger.information(fmt::format(
				"{},{}: Command canceled. Device is not connected. Command will not be retried.",
				Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_FAILED, Logger);
		}

		bool Sent;
		std::chrono::time_point<std::chrono::high_resolution_clock> rpc_submitted =
			std::chrono::high_resolution_clock::now();
		std::shared_ptr<CommandManager::promise_type_t> rpc_endpoint =
			CommandManager()->PostCommand(RPCID, Command, Cmd.SerialNumber, Cmd.Command, Params,
										  Cmd.UUID, Sent, true, Deferred,WaitTimeInMs);

		if (RetryLater && (!Sent || rpc_endpoint == nullptr)) {
			Logger.information(fmt::format("{},{}: Pending completion. Device is not connected.",
										   Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_PENDING, Logger);
		}

		if (!RetryLater && !Sent) {
			Logger.information(fmt::format(
				"{},{}: Command canceled. Device is not connected. Command will not be retried.",
				Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_FAILED, Logger);
		}

		Cmd.Executed = Utils::Now();

		Logger.information(fmt::format("{},{}: Command sent.", Cmd.UUID, RPCID));
		std::future<CommandManager::objtype_t> rpc_future(rpc_endpoint->get_future());
		auto rpc_result = rpc_future.wait_for(WaitTimeInMs);
		if (rpc_result == std::future_status::ready) {
			std::chrono::duration<double, std::milli> rpc_execution_time =
				std::chrono::high_resolution_clock::now() - rpc_submitted;
			auto rpc_answer = rpc_future.get();

			if (Cmd.Command == uCentralProtocol::CONFIGURE) {
				ConfigureCommandMetadata Meta;
				const bool HasMeta = ExtractConfigureMetadata(Cmd.Details, Meta);
				const bool AllowError1 =
					MicroServiceConfigGetBool("configure.kafka.allow_error1_success", true);

				ConfigureOutcomeDecision Decision;
				EvaluateConfigureReply(Cmd.SerialNumber, Meta.ConfigurationUUID, rpc_answer,
									   AllowError1, Decision);

				if (OutShouldRollback != nullptr) {
					*OutShouldRollback = Decision.ShouldRollbackDevices;
				}

				if (rpc_answer && rpc_answer->has(uCentralProtocol::RESULT)) {
					std::stringstream ResultText;
					Poco::JSON::Stringifier::stringify(rpc_answer->get(uCentralProtocol::RESULT),
													   ResultText);
					Cmd.Results = ResultText.str();
				}
				Cmd.ErrorCode = Decision.HasExplicitError ? Decision.ExplicitErrorCode : 0;
				Cmd.ErrorText = Decision.SanitizedErrorText;
				Cmd.executionTime = rpc_execution_time.count();
				Cmd.Completed = Utils::Now();

				if (!Decision.ValidEnvelopeAndIdentity || !HasMeta) {
					Cmd.Status = "failed";
					Logger.information(fmt::format("{},{}: Configure confirmation failed: {}.",
												   Cmd.UUID, RPCID, Decision.SanitizedErrorText));
					if (PersistCommandStatusAndRespond(Cmd, Response, Handler,
													   Storage::CommandExecutionType::COMMAND_FAILED,
													   Logger) &&
						HasMeta) {
						EmitConfigureOutcomeKafkaEvent(Cmd.SerialNumber, Cmd.Completed, Cmd.UUID,
													   Meta.ConfigurationUUID, Decision, nullptr);
					}
					return;
				}

				Cmd.Status = "completed";
				const bool StrictFail =
					(Cmd.ErrorCode != 0 && Handler && Handler->GetBoolParameter("strict", false));
				if (StrictFail) {
					Decision.CanonicalSuccess = false;
					Logger.information(
						fmt::format("Command failed with error on device: {}  Reason: {}.",
									Cmd.ErrorCode, Cmd.ErrorText));
					if (PersistCommandStatusAndRespond(Cmd, Response, Handler,
													   Storage::CommandExecutionType::COMMAND_FAILED,
													   Logger)) {
						EmitConfigureOutcomeKafkaEvent(Cmd.SerialNumber, Cmd.Completed, Cmd.UUID,
													   Meta.ConfigurationUUID, Decision, nullptr);
					}
					return;
				}

				if (!StorageService()->AddCommand(
						Cmd.SerialNumber, Cmd, Storage::CommandExecutionType::COMMAND_COMPLETED)) {
					if (Handler != nullptr) {
						Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
					}
					return;
				}

				EmitConfigureOutcomeKafkaEvent(
					Cmd.SerialNumber, Cmd.Completed, Cmd.UUID, Meta.ConfigurationUUID, Decision,
					Decision.CanonicalSuccess ? Meta.Config : nullptr);

				if (ObjectToReturn && Handler) {
					Handler->ReturnObject(*ObjectToReturn);
				} else {
					Poco::JSON::Object O;
					Cmd.to_json(O);
					if (Handler)
						Handler->ReturnObject(O);
				}
				Logger.information(
					fmt::format("{},{}: Completed in {:.3f}ms.", Cmd.UUID, RPCID, Cmd.executionTime));
				return;
			}

			if (!rpc_answer->has(uCentralProtocol::RESULT) ||
				!rpc_answer->isObject(uCentralProtocol::RESULT)) {
				SetCommandStatus(Cmd, Request, Response, Handler,
								 Storage::CommandExecutionType::COMMAND_FAILED, Logger);
				Logger.information(
					fmt::format("{},{}: Invalid response. Missing result.", Cmd.UUID, RPCID));
				return;
			}

			auto ResultFields =
				rpc_answer->get(uCentralProtocol::RESULT).extract<Poco::JSON::Object::Ptr>();
			if (!ResultFields->has(uCentralProtocol::STATUS) ||
				!ResultFields->isObject(uCentralProtocol::STATUS)) {
				Cmd.executionTime = rpc_execution_time.count();
				if (Cmd.Command == "ping") {
					SetCommandStatus(Cmd, Request, Response, Handler,
									 Storage::CommandExecutionType::COMMAND_COMPLETED, Logger);
					Logger.information(fmt::format(
						"{},{}: Invalid response from device (ping: fix override). Missing status.",
						Cmd.UUID, RPCID));
				} else {
					SetCommandStatus(Cmd, Request, Response, Handler,
									 Storage::CommandExecutionType::COMMAND_FAILED, Logger);
					Logger.information(fmt::format(
						"{},{}: Invalid response from device. Missing status.", Cmd.UUID, RPCID));
				}
				return;
			}

			std::ostringstream ResultFieldsLog;
			ResultFields->stringify(ResultFieldsLog);
			Logger.debug(
				fmt::format("{},{}: RPC response: {}.", Cmd.UUID, RPCID, ResultFieldsLog.str()));

			auto StatusInnerObj =
				ResultFields->get(uCentralProtocol::STATUS).extract<Poco::JSON::Object::Ptr>();
			if (StatusInnerObj->has(uCentralProtocol::ERROR))
				Cmd.ErrorCode = StatusInnerObj->get(uCentralProtocol::ERROR);
			if (StatusInnerObj->has(uCentralProtocol::TEXT))
				Cmd.ErrorText = StatusInnerObj->get(uCentralProtocol::TEXT).toString();
			std::stringstream ResultText;
			if (rpc_answer->has(uCentralProtocol::RESULT)) {
				if (Cmd.Command == uCentralProtocol::WIFISCAN) {
					auto ScanObj = rpc_answer->get(uCentralProtocol::RESULT)
									   .extract<Poco::JSON::Object::Ptr>();
					ParseWifiScan(ScanObj, ResultText, Logger);
				} else {
					Poco::JSON::Stringifier::stringify(rpc_answer->get(uCentralProtocol::RESULT),
													   ResultText);
				}
			}
			if (rpc_answer->has(uCentralProtocol::RESULT_64)) {
				uint64_t sz = 0;
				if (rpc_answer->has(uCentralProtocol::RESULT_SZ))
					sz = rpc_answer->get(uCentralProtocol::RESULT_SZ);
				std::string UnCompressedData;
				Utils::ExtractBase64CompressedData(
					rpc_answer->get(uCentralProtocol::RESULT_64).toString(), UnCompressedData, sz);
				Poco::JSON::Stringifier::stringify(UnCompressedData, ResultText);
			}
			Cmd.Results = ResultText.str();
			Cmd.Status = "completed";
			Cmd.Completed = Utils::Now();
			Cmd.executionTime = rpc_execution_time.count();

			if (Cmd.ErrorCode && (Cmd.Command == uCentralProtocol::TRACE ||
								  Cmd.Command == uCentralProtocol::SCRIPT)) {
				Cmd.WaitingForFile = 0;
				Cmd.AttachDate = Cmd.AttachSize = 0;
				Cmd.AttachType = "";
			}

			// If the command fails on the device we should show it as failed and not return 200 OK
			// exception is configure command which only reported failed in strict validation mode
			if (Cmd.ErrorCode &&
				(Cmd.Command != uCentralProtocol::CONFIGURE ||
					(Cmd.Command == uCentralProtocol::CONFIGURE && Handler->GetBoolParameter("strict", false))
				))
			{
				Logger.information(fmt::format(
				"Command failed with error on device: {}  Reason: {}.",
				Cmd.ErrorCode, Cmd.ErrorText));
				return SetCommandStatus(Cmd, Request, Response, Handler,
								Storage::CommandExecutionType::COMMAND_FAILED, Logger);
			}

			if (Cmd.ErrorCode == 0 && Cmd.Command == uCentralProtocol::CONFIGURE) {
				//	we need to post a kafka event for this.
				if (Params.has(uCentralProtocol::CONFIG) && Params.isObject(uCentralProtocol::CONFIG)) {
					auto Config = Params.get(uCentralProtocol::CONFIG)
									  .extract<Poco::JSON::Object::Ptr>();
					DeviceConfigurationChangeKafkaEvent KEvent(
						Utils::SerialNumberToInt(Cmd.SerialNumber), Utils::Now(),
						Config);
						
				}
			}

			//	Add the completed command to the database...
			StorageService()->AddCommand(Cmd.SerialNumber, Cmd,
										 Storage::CommandExecutionType::COMMAND_COMPLETED);

			if (ObjectToReturn && Handler) {
				Handler->ReturnObject(*ObjectToReturn);
			} else {
				Poco::JSON::Object O;
				Cmd.to_json(O);
				if (Handler)
					Handler->ReturnObject(O);
			}
			Logger.information(
				fmt::format("{},{}: Completed in {:.3f}ms.", Cmd.UUID, RPCID, Cmd.executionTime));
			return;
		}
		CommandManager()->RemovePendingCommand(RPCID);
		if (RetryLater) {
			Logger.information(fmt::format("{},{}: Pending completion.", Cmd.UUID, RPCID));
			SetCommandStatus(Cmd, Request, Response, Handler,
							 Storage::CommandExecutionType::COMMAND_PENDING, Logger);
		} else {
			Logger.information(fmt::format(
				"{},{}: Command canceled. Device is not connected. Command will not be retried.",
				Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_FAILED, Logger);
		}
	}
} // namespace OpenWifi::RESTAPI_RPC
