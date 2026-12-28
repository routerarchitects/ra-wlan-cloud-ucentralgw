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
#include "ParseWifiScan.h"
#include "StorageService.h"
#include "framework/RESTAPI_Handler.h"
#include "framework/ow_constants.h"
#include "framework/utils.h"
#include <GWKafkaEvents.h>

namespace OpenWifi::RESTAPI_RPC {
	namespace {
		Storage::CommandExecutionType ReadUpgradeAcknowledgement(
			const Poco::JSON::Object::Ptr &Reply, GWObjects::CommandDetails &Command) {
			using Status = Storage::CommandExecutionType;
			Command.ErrorCode = 1;
			Command.ErrorText = "Invalid upgrade acknowledgement";
			const auto Version = Reply->get(uCentralProtocol::JSONRPC);
			if (!Version.isString() || Version.toString() != uCentralProtocol::JSONRPC_VERSION) {
				return Status::COMMAND_FAILED;
			}

			const bool HasError = Reply->has(uCentralProtocol::ERROR);
			const bool HasResult = Reply->has(uCentralProtocol::RESULT);
			if (HasError == HasResult) {
				return Status::COMMAND_FAILED;
			}
			const auto ReplyBody =
				Reply->getObject(HasError ? uCentralProtocol::ERROR : uCentralProtocol::RESULT);
			if (!ReplyBody) {
				return Status::COMMAND_FAILED;
			}
			const auto DeviceStatus =
				HasError ? ReplyBody : ReplyBody->getObject(uCentralProtocol::STATUS);
			if (!DeviceStatus) {
				return Status::COMMAND_FAILED;
			}
			const auto Code = DeviceStatus->get(HasError ? "code" : uCentralProtocol::ERROR);
			const auto Message = DeviceStatus->get(HasError ? "message" : uCentralProtocol::TEXT);
			if (!Code.isInteger() || Code.isBoolean() || (HasError && !Message.isString())) {
				return Status::COMMAND_FAILED;
			}
			const bool NegativeCode = Code.isSigned() && Code.convert<std::int64_t>() < 0;
			if (!HasError && NegativeCode) {
				return Status::COMMAND_FAILED;
			}
			if (!NegativeCode) {
				Command.ErrorCode = Code.convert<std::uint64_t>();
			}
			if (HasError && Command.ErrorCode == 0) {
				Command.ErrorCode = 1;
			}
			Command.ErrorText = Message.isString() ? Message.toString() : "";
			std::ostringstream ResultText;
			ReplyBody->stringify(ResultText);
			Command.Results = ResultText.str();
			if (Command.ErrorCode == 0) {
				return Status::COMMAND_COMPLETED;
			}
			if (Command.ErrorText.empty()) {
				Command.ErrorText = "Device rejected the upgrade";
			}
			return Status::COMMAND_FAILED;
		}
	}

	void SetCommandStatus(GWObjects::CommandDetails &Cmd,
						  [[maybe_unused]] Poco::Net::HTTPServerRequest &Request,
						  [[maybe_unused]] Poco::Net::HTTPServerResponse &Response,
						  RESTAPIHandler *Handler, OpenWifi::Storage::CommandExecutionType Status,
						  Poco::Logger &Logger, DispatchPolicy Policy) {
		// Configure is staged before dispatch. The correlated RPC reply owns its terminal history.
		const bool Configure = Cmd.Command == uCentralProtocol::CONFIGURE;
		if (Configure) {
			Cmd.Status = StorageService()->to_string(Status);
		}
		const bool Persisted = Configure || StorageService()->AddCommand(
			Cmd.SerialNumber, Cmd, Status, Policy == DispatchPolicy::OnlineOnly);
		if (!Persisted) {
			Logger.error(fmt::format("{}: Failed to persist {} command status in storage.",
									 Cmd.UUID, StorageService()->to_string(Status)));
			if (Policy != DispatchPolicy::OnlineOnly) {
				if (Handler != nullptr)
					return Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
				return;
			}
			if (Cmd.Status.empty()) {
				Cmd.Status = StorageService()->to_string(Status);
			}
			if (Cmd.Completed == 0 &&
				(Status == Storage::CommandExecutionType::COMMAND_COMPLETED ||
				 Status == Storage::CommandExecutionType::COMMAND_TIMEDOUT ||
				 Status == Storage::CommandExecutionType::COMMAND_FAILED ||
				 Status == Storage::CommandExecutionType::COMMAND_EXPIRED)) {
				Cmd.Completed = Utils::Now();
			}
		}
		if (Handler == nullptr) {
			// nothing to process/return
			return;
		}
		Poco::JSON::Object RetObj;
		Cmd.to_json(RetObj);
		Poco::Net::HTTPResponse::HTTPStatus cmd_status = Poco::Net::HTTPResponse::HTTP_OK;
		if (Cmd.ErrorCode > 0) {
			// command returned error
			cmd_status = Poco::Net::HTTPResponse::HTTP_BAD_REQUEST;
			if (Cmd.Command == uCentralProtocol::CONFIGURE) {
				// special handling for configure command
				if (!Handler->GetBoolParameter("strict", false)) {
					// in non-strict mode return success for failed configure command
					cmd_status = Poco::Net::HTTPResponse::HTTP_OK;
				}
			}
		}
		return Handler->ReturnObject(RetObj, cmd_status);
	}

	void WaitForCommand(uint64_t RPCID, APCommands::Commands Command, bool RetryLater,
						GWObjects::CommandDetails &Cmd, Poco::JSON::Object &Params,
						Poco::Net::HTTPServerRequest &Request,
						Poco::Net::HTTPServerResponse &Response,
						std::chrono::milliseconds WaitTimeInMs, Poco::JSON::Object *ObjectToReturn,
						RESTAPIHandler *Handler, Poco::Logger &Logger, bool Deferred,
						DispatchPolicy Policy) {

		Logger.information(fmt::format("{},{}: New {} command. User={} Serial={} Details={}. ", Cmd.UUID,
									   RPCID, Cmd.Command, Cmd.SubmittedBy, Cmd.SerialNumber, Cmd.Details));
		if (Command != APCommands::Commands::configure) {
			Cmd.Submitted = Utils::Now();
		}
		Cmd.Executed = 0;
		const bool OnlineOnly = Policy == DispatchPolicy::OnlineOnly;

		// 	if the command should be executed in the future, or if the device is not connected,
		// 	then we should just add the command to
		//	the DB and let it figure out when to deliver the command.
		auto SerialNumberInt = Utils::SerialNumberToInt(Cmd.SerialNumber);
		const bool Connected = GetAPServer()->Connected(SerialNumberInt);
		if (OnlineOnly && !Connected) {
			return Handler->BadRequest(RESTAPI::Errors::DeviceNotConnected);
		}
		if (!OnlineOnly && (Cmd.RunAt || (!Connected && RetryLater))) {
			Logger.information(fmt::format(
				"{},{}: Command will be run in the future or when device is connected again.",
				Cmd.UUID, RPCID));
			SetCommandStatus(Cmd, Request, Response, Handler,
							 Storage::CommandExecutionType::COMMAND_PENDING, Logger);
			return;
		} else if (!Connected && !RetryLater) {
			Logger.information(fmt::format(
				"{},{}: Command canceled. Device is not connected. Command will not be retried.",
				Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_FAILED, Logger);
		}

		if (Command == APCommands::Commands::configure && !StorageService()->StartConfigureDispatch(Cmd.UUID)) {
			return Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
		}

		const bool StrictConfigure =
			(Command == APCommands::Commands::configure && Handler != nullptr &&
			 Handler->GetBoolParameter("strict", false));
		bool Sent;
		std::chrono::time_point<std::chrono::high_resolution_clock> rpc_submitted =
			std::chrono::high_resolution_clock::now();
		std::shared_ptr<CommandManager::promise_type_t> rpc_endpoint =
			CommandManager()->PostCommand(RPCID, Command, Cmd.SerialNumber, Cmd.Command, Params,
										  Cmd.UUID, Sent, true, Deferred, WaitTimeInMs, OnlineOnly,
										  StrictConfigure);

		if (OnlineOnly && (!Sent || rpc_endpoint == nullptr)) {
			return Handler->BadRequest(RESTAPI::Errors::DeviceNotConnected);
		}

		if (RetryLater && (!Sent || rpc_endpoint == nullptr)) {
			Logger.information(fmt::format("{},{}: Pending completion. Device is not connected.",
										   Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Command == APCommands::Commands::upgrade
										? Storage::CommandExecutionType::COMMAND_RETRYING
										: Storage::CommandExecutionType::COMMAND_PENDING,
									Logger);
		}

		if (!RetryLater && !Sent) {
			Logger.information(fmt::format(
				"{},{}: Command canceled. Device is not connected. Command will not be retried.",
				Cmd.UUID, RPCID));
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_FAILED, Logger);
		}

		if (Command == APCommands::Commands::configure) {
			StorageService()->MarkConfigureSent(Cmd.UUID);
		}

		Cmd.Executed = Utils::Now();

		Logger.information(fmt::format("{},{}: Command sent.", Cmd.UUID, RPCID));
		std::future<CommandManager::objtype_t> rpc_future(rpc_endpoint->get_future());
		auto rpc_result = rpc_future.wait_for(WaitTimeInMs);
		if (OnlineOnly) {
			CommandManager()->RemoveOnlineOnlyReply(RPCID);
		}
		if (rpc_result == std::future_status::ready) {
			std::chrono::duration<double, std::milli> rpc_execution_time =
				std::chrono::high_resolution_clock::now() - rpc_submitted;
			auto rpc_answer = rpc_future.get();
			if (OnlineOnly) {
				Cmd.executionTime = rpc_execution_time.count();
				const auto Status = ReadUpgradeAcknowledgement(rpc_answer, Cmd);
				return SetCommandStatus(Cmd, Request, Response, Handler, Status, Logger, Policy);
			}
			// CommandManager::CompleteConfigureCommand() owns persistence, Devices resolution,
			// and Kafka outcome emission for all configure replies. Re-read the persisted row here.
			if (Command == APCommands::Commands::configure) {
				GWObjects::CommandDetails PersistedCmd;
				if (!StorageService()->GetCommand(Cmd.UUID, PersistedCmd)) {
					Logger.error(fmt::format(
						"{},{}: Failed to reload persisted configure command.", Cmd.UUID, RPCID));
					if (Handler != nullptr) {
						Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
					}
					return;
				}
				Cmd = PersistedCmd;
				if (Cmd.Status == "pending" || Cmd.Status == "executing" ||
					Cmd.Status == "executed") {
					Logger.error(fmt::format(
						"{},{}: Configure command did not reach terminal status (status={}).",
						Cmd.UUID, RPCID, Cmd.Status));
					if (Handler != nullptr) {
						Handler->ReturnStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
					}
					return;
				}
				if (Handler == nullptr) {
					return;
				}
				Poco::Net::HTTPResponse::HTTPStatus cmd_status = Poco::Net::HTTPResponse::HTTP_OK;
				if (Cmd.ErrorCode > 0 && StrictConfigure) {
					cmd_status = Poco::Net::HTTPResponse::HTTP_BAD_REQUEST;
				}
				if (cmd_status == Poco::Net::HTTPResponse::HTTP_OK && Cmd.Status == "completed" &&
					Cmd.ErrorCode == 0 && ObjectToReturn != nullptr) {
					Handler->ReturnObject(*ObjectToReturn);
				} else {
					Poco::JSON::Object O;
					Cmd.to_json(O);
					Handler->ReturnObject(O, cmd_status);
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

			//	Add the completed command to the database...
			StorageService()->AddCommand(Cmd.SerialNumber, Cmd, Storage::CommandExecutionType::COMMAND_COMPLETED);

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
		if (OnlineOnly) {
			return SetCommandStatus(Cmd, Request, Response, Handler,
									Storage::CommandExecutionType::COMMAND_TIMEDOUT, Logger, Policy);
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
