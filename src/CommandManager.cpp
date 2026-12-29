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

#include <algorithm>

#include "Poco/JSON/Parser.h"
#include "Poco/URI.h"

#include "AP_ServerProvider.h"
#include "AP_WS_Server.h"
#include "CommandManager.h"
#include "ConfigureOutcomeEvaluator.h"
#include "GWKafkaEvents.h"
#include "StorageService.h"
#include "framework/MicroServiceFuncs.h"
#include "framework/ow_constants.h"
#include "framework/utils.h"

using namespace std::chrono_literals;

namespace OpenWifi {

	void CommandManager::run() {
		Utils::SetThreadName("cmd:mgr");
		Running_ = true;

		Poco::AutoPtr<Poco::Notification> NextMsg(ResponseQueue_.waitDequeueNotification());
		while (NextMsg && Running_) {
			auto Resp = dynamic_cast<RPCResponseNotification *>(NextMsg.get());

			try {
				if (Resp != nullptr) {
					Poco::JSON::Object::Ptr Payload = Resp->Payload_;
					std::string SerialNumberStr = Utils::IntToSerialNumber(Resp->SerialNumber_);

					if (!Payload->has(uCentralProtocol::ID)) {
						poco_error(Logger(),
								   fmt::format("({}): Invalid RPC response.", SerialNumberStr));
					} else {
						uint64_t ID = Payload->get(uCentralProtocol::ID);
						if (ID > 1) {
							poco_debug(Logger(), fmt::format("({}): Processing {} response.",
															 SerialNumberStr, ID));
							std::unique_lock Lock(LocalMutex_);
							auto RPC = OutStandingRequests_.find(ID);
							if (RPC == OutStandingRequests_.end()) {
								poco_debug(Logger(), fmt::format("({}): RPC {} cannot be found.",
																 SerialNumberStr, ID));
							} else if (RPC->second.SerialNumber != Resp->SerialNumber_) {
								poco_debug(
									Logger(),
									fmt::format("({}): RPC {} serial number mismatch {}!={}.",
												SerialNumberStr, ID, RPC->second.SerialNumber,
												Resp->SerialNumber_));
							} else {
								std::shared_ptr<promise_type_t> TmpRpcEntry;
								std::chrono::duration<double, std::milli> rpc_execution_time =
									std::chrono::high_resolution_clock::now() -
									RPC->second.submitted;
								poco_debug(Logger(),
										   fmt::format("({}): Received RPC answer {}. Command={}",
													   SerialNumberStr, ID,
													   APCommands::to_string(RPC->second.Command)));
								if (RPC->second.Command != APCommands::Commands::configure &&
									!Payload->has(uCentralProtocol::RESULT)) {
									poco_warning(
										Logger(),
										fmt::format("({}): Ignoring non-result RPC reply {} for "
													"non-configure command {}.",
													SerialNumberStr, ID,
													APCommands::to_string(RPC->second.Command)));
								} else if (RPC->second.Command == APCommands::Commands::script) {
									CompleteScriptCommand(RPC->second, Payload, rpc_execution_time);
								} else if (RPC->second.Command == APCommands::Commands::telemetry) {
									CompleteTelemetryCommand(RPC->second, Payload,
															 rpc_execution_time);
								} else if (RPC->second.Command == APCommands::Commands::configure) {
									auto Waiter = RPC->second.rpc_entry;
									PendingConfigureKafkaOutcome PendingKafka;
									struct ConfigureCleanupGuard {
										std::unique_lock<std::mutex> &Lock;
										std::map<std::uint64_t, CommandInfo> &Requests;
										std::uint64_t RequestId;
										std::shared_ptr<promise_type_t> Waiter;
										Poco::JSON::Object::Ptr Reply;
										bool Erased = false;
										void ReleaseAndUnlock() {
											if (!Erased) {
												Requests.erase(RequestId);
												Erased = true;
											}
											if (Lock.owns_lock()) {
												Lock.unlock();
											}
										}
										void NotifyWaiter() {
											if (auto W = std::exchange(Waiter, nullptr)) {
												try {
													W->set_value(Reply);
												} catch (...) {
												}
											}
										}
										~ConfigureCleanupGuard() {
											ReleaseAndUnlock();
											NotifyWaiter();
										}
									} Cleanup{Lock, OutStandingRequests_, ID, Waiter, Payload};

									CompleteConfigureCommand(RPC->second, Payload,
															 rpc_execution_time, PendingKafka);
									Cleanup.ReleaseAndUnlock();
									Cleanup.NotifyWaiter();
									if (PendingKafka.ShouldEmit) {
										if (HasTestHooks_.load(std::memory_order_acquire)) {
											std::function<void()> KafkaHook;
											{
												std::lock_guard HookLock(TestHookMutex_);
												KafkaHook = OnBeforeConfigureKafkaForTest_;
											}
											if (KafkaHook) {
												KafkaHook();
											}
										}
										EmitConfigureOutcomeKafkaEvent(
											PendingKafka.SerialNumber, PendingKafka.Timestamp,
											PendingKafka.CommandUUID,
											PendingKafka.ConfigurationUUID, PendingKafka.Decision,
											PendingKafka.Config);
										if (HasTestHooks_.load(std::memory_order_acquire)) {
											std::function<void(const std::string &)> CompleteHook;
											{
												std::lock_guard HookLock(TestHookMutex_);
												CompleteHook = OnAfterConfigureKafkaForTest_;
											}
											if (CompleteHook) {
												CompleteHook(PendingKafka.CommandUUID);
											}
										}
									}
								} else {
									StorageService()->CommandCompleted(RPC->second.UUID, Payload,
																	   rpc_execution_time, true);
									if (RPC->second.rpc_entry) {
										TmpRpcEntry = RPC->second.rpc_entry;
									}
									RPC->second.State = 0;
									OutStandingRequests_.erase(ID);
									if (TmpRpcEntry != nullptr)
										TmpRpcEntry->set_value(Payload);
								}
							}
						}
					}
				}
			} catch (const Poco::Exception &E) {
				Logger().log(E);
			} catch (...) {
				poco_warning(Logger(), "Exception occurred during run.");
			}
			NextMsg = ResponseQueue_.waitDequeueNotification();
		}
		poco_information(Logger(), "RPC Command processor stopping.");
	}

	bool CommandManager::CompleteTelemetryCommand(
		CommandInfo &Command, [[maybe_unused]] const Poco::JSON::Object::Ptr &Payload,
		std::chrono::duration<double, std::milli> rpc_execution_time) {
		std::shared_ptr<promise_type_t> TmpRpcEntry;

		StorageService()->CommandCompleted(Command.UUID, Payload, rpc_execution_time, true);

		if (Command.rpc_entry) {
			TmpRpcEntry = Command.rpc_entry;
		}
		Command.State = 0;

		OutStandingRequests_.erase(Command.Id);
		if (TmpRpcEntry != nullptr)
			TmpRpcEntry->set_value(Payload);
		return true;
	}

	bool CommandManager::CompleteConfigureCommand(
		const CommandInfo &Command, const Poco::JSON::Object::Ptr &Payload,
		std::chrono::duration<double, std::milli> rpc_execution_time,
		PendingConfigureKafkaOutcome &PendingKafka) {
		PendingKafka = PendingConfigureKafkaOutcome{};

		const std::string SerialStr = Utils::IntToSerialNumber(Command.SerialNumber);
		GWObjects::CommandDetails Cmd;
		if (!StorageService()->GetCommand(Command.UUID, Cmd)) {
			poco_warning(Logger(),
						 fmt::format("({}): Configure command {} not found in storage; failing closed.",
									 SerialStr, Command.UUID));
			return false;
		}

		ConfigureCommandMetadata Meta;
		if (!ExtractConfigureMetadata(Cmd.Details, Meta)) {
			poco_warning(Logger(),
						 fmt::format("({}): Configure command {} missing valid metadata; failing closed.",
									 SerialStr, Command.UUID));
			return false;
		}

		const bool AllowError1 =
			MicroServiceConfigGetBool("configure.kafka.allow_error1_success", true);
		ConfigureOutcomeDecision Decision;
		EvaluateConfigureReply(Cmd.SerialNumber, Meta.ConfigurationUUID, Payload, AllowError1,
							   Decision);

		const bool StrictFail =
			(Command.StrictConfigure && Decision.HasExplicitError &&
			 Decision.ExplicitErrorCode != 0);
		if (StrictFail) {
			Decision.CanonicalSuccess = false;
		}

		std::string ResultsStr;
		if (Payload && Payload->has(uCentralProtocol::RESULT)) {
			std::ostringstream ResultStream;
			Poco::JSON::Stringifier::stringify(Payload->get(uCentralProtocol::RESULT), ResultStream);
			ResultsStr = ResultStream.str();
		} else if (Payload && Payload->has(uCentralProtocol::ERROR)) {
			std::ostringstream ErrorStream;
			Poco::JSON::Stringifier::stringify(Payload->get(uCentralProtocol::ERROR), ErrorStream);
			ResultsStr = ErrorStream.str();
		}

		const std::uint64_t PersistErrorCode =
			Decision.HasExplicitError && Decision.ValidEnvelopeAndIdentity
				? Decision.ExplicitErrorCode
				: (Decision.ForceCommandFailed ? 1ULL : 0ULL);
		const std::string PersistStatus =
			(Decision.ForceCommandFailed || StrictFail) ? "failed" : "completed";
		const std::uint64_t Now = Utils::Now();
		bool Transitioned = false;
		if (!StorageService()->CompleteConfigureRecord(
				Command.UUID, Now, PersistErrorCode, Decision.SanitizedErrorText, ResultsStr,
				PersistStatus, rpc_execution_time.count(), Transitioned)) {
			poco_error(Logger(),
					   fmt::format("({}): Failed to persist configure outcome for {}.",
								   Cmd.SerialNumber, Command.UUID));
			return false;
		}
		if (!Transitioned) {
			poco_debug(Logger(),
					   fmt::format("({}): Configure command {} already finalized; skipping side effects.",
								   Cmd.SerialNumber, Command.UUID));
			return true;
		}

		if (HasTestHooks_.load(std::memory_order_acquire)) {
			std::function<void()> ResolveHook;
			{
				std::lock_guard HookLock(TestHookMutex_);
				ResolveHook = OnBeforeConfigureResolveForTest_;
			}
			if (ResolveHook) {
				ResolveHook();
			}
		}

		const bool Applied = Decision.ValidEnvelopeAndIdentity && !Decision.ShouldRollbackDevices;
		StorageService()->ResolveConfigureAcknowledgement(
			Cmd.SerialNumber, Command.UUID, Meta.ConfigurationUUID, Applied,
			Decision.ValidEnvelopeAndIdentity);

		PendingKafka.ShouldEmit = true;
		PendingKafka.SerialNumber = Cmd.SerialNumber;
		PendingKafka.Timestamp = Now;
		PendingKafka.CommandUUID = Command.UUID;
		PendingKafka.ConfigurationUUID = Meta.ConfigurationUUID;
		PendingKafka.Decision = std::move(Decision);
		PendingKafka.Config = PendingKafka.Decision.CanonicalSuccess ? Meta.Config : nullptr;
		return true;
	}

	bool CommandManager::CompleteScriptCommand(
		CommandInfo &Command, const Poco::JSON::Object::Ptr &Payload,
		std::chrono::duration<double, std::milli> rpc_execution_time) {
		bool Reply = true;
		std::shared_ptr<promise_type_t> TmpRpcEntry;

		if (Command.rpc_entry) {
			TmpRpcEntry = Command.rpc_entry;
		}
		if (Command.State == 2) {
			//	 look at the payload to see if we should continue or not...
			if (Payload->has("result")) {
				auto Result = Payload->getObject("result");
				if (Result->has("status")) {
					auto Status = Result->getObject("status");

					std::uint64_t Error = Status->get("error");
					if (Error == 0) {
						StorageService()->CommandCompleted(Command.UUID, Payload,
														   rpc_execution_time, true);
						Command.State = 1;
					} else {
						StorageService()->CommandCompleted(Command.UUID, Payload,
														   rpc_execution_time, true);
						std::string ErrorTxt = Status->get("result");
						StorageService()->CancelWaitFile(Command.UUID, ErrorTxt);
						Command.State = 0;
					}
				} else {
				}
			} else {
				Command.State = 0;
			}
		} else if (Command.State == 1) {
			StorageService()->CommandCompleted(Command.UUID, Payload, rpc_execution_time, true);
			if (Command.Deferred) {
				Reply = false;
			}
			Command.State = 0;
		}

		if (Command.State == 0) {
			OutStandingRequests_.erase(Command.Id);
		}
		if (Reply && TmpRpcEntry != nullptr)
			TmpRpcEntry->set_value(Payload);

		return true;
	}

	int CommandManager::Start() {
		poco_notice(Logger(), "Starting...");

		commandTimeOut_ = MicroServiceConfigGetInt("command.timeout", 4 * 60 * 60);
		commandRetry_ = MicroServiceConfigGetInt("command.retry", 120);
		janitorInterval_ = MicroServiceConfigGetInt("command.janitor", 2 * 60); //	1 hour
		queueInterval_ = MicroServiceConfigGetInt("command.queue", 30);

		ManagerThread.start(*this);

		JanitorCallback_ = std::make_unique<Poco::TimerCallback<CommandManager>>(
			*this, &CommandManager::onJanitorTimer);
		JanitorTimer_.setStartInterval(10000);
		JanitorTimer_.setPeriodicInterval(janitorInterval_ * 1000); // 1 hours
		JanitorTimer_.start(*JanitorCallback_, MicroServiceTimerPool());

		CommandRunnerCallback_ = std::make_unique<Poco::TimerCallback<CommandManager>>(
			*this, &CommandManager::onCommandRunnerTimer);
		CommandRunnerTimer_.setStartInterval(10000);
		CommandRunnerTimer_.setPeriodicInterval(queueInterval_ * 1000); // 1 hours
		CommandRunnerTimer_.start(*CommandRunnerCallback_, MicroServiceTimerPool());

		return 0;
	}

	void CommandManager::Stop() {
		poco_notice(Logger(), "Stopping...");
		Running_ = false;
		JanitorTimer_.stop();
		CommandRunnerTimer_.stop();
		ResponseQueue_.wakeUpAll();
		ManagerThread.wakeUp();
		ManagerThread.join();
		poco_notice(Logger(), "Stopped...");
	}

	void CommandManager::WakeUp() {
		poco_notice(Logger(), "Waking up...");
		ManagerThread.wakeUp();
	}

	void CommandManager::onJanitorTimer([[maybe_unused]] Poco::Timer &timer) {
		Utils::SetThreadName("cmd:janitor");
		Poco::Logger &MyLogger = Poco::Logger::get("CMD-MGR-JANITOR");
		std::string TimeOutError("No response.");

		std::vector<CommandInfo> Expired;
		std::size_t Remaining = 0;
		{
			std::lock_guard Lock(LocalMutex_);
			auto now = std::chrono::high_resolution_clock::now();
			for (auto request = OutStandingRequests_.begin();
				 request != OutStandingRequests_.end();) {
				std::chrono::duration<double, std::milli> delta = now - request->second.submitted;
				if (delta > 10min) {
					MyLogger.debug(fmt::format("{}: Command={} for {} Timed out.",
											   request->second.UUID,
											   APCommands::to_string(request->second.Command),
											   Utils::IntToSerialNumber(request->second.SerialNumber)));
					Expired.push_back(std::move(request->second));
					request = OutStandingRequests_.erase(request);
				} else {
					++request;
				}
			}
			Remaining = OutStandingRequests_.size();
		}

		for (auto &Cmd : Expired) {
			if ((Cmd.Command == APCommands::Commands::script && Cmd.Deferred) ||
				(Cmd.Command == APCommands::Commands::trace)) {
				StorageService()->CancelWaitFile(Cmd.UUID, TimeOutError);
			}
			StorageService()->SetCommandTimedOut(Cmd.UUID);
		}
		poco_information(MyLogger, fmt::format("Outstanding-requests {}", Remaining));
	}

	bool CommandManager::IsCommandRunning(const std::string &C) {
		std::lock_guard Lock(LocalMutex_);
		return std::any_of(
			OutStandingRequests_.begin(), OutStandingRequests_.end(),
			[C](const std::pair<std::uint64_t, CommandInfo> &r) { return r.second.UUID == C; });
	}

	CommandManager::CommandReservation::~CommandReservation() {
		if (Manager_) {
			std::lock_guard Lock(Manager_->LocalMutex_);
			Manager_->CommandReservations_.erase(Serial_);
		}
	}

	CommandManager::CommandReservation CommandManager::ReserveCommand(
		const std::string &SerialNumber, const std::string &UUID, APCommands::Commands Command,
		std::string &BusyUUID, APCommands::Commands &BusyCommand) {
		if (HasTestHooks_.load(std::memory_order_acquire)) {
			std::function<void(const std::string &)> ReserveHook;
			{
				std::lock_guard HookLock(TestHookMutex_);
				ReserveHook = OnBeforeReserveForTest_;
			}
			if (ReserveHook) {
				ReserveHook(SerialNumber);
			}
		}
		auto Serial = Utils::SerialNumberToInt(SerialNumber);
		std::lock_guard Lock(LocalMutex_);
		if (auto Existing = CommandReservations_.find(Serial); Existing != CommandReservations_.end()) {
			BusyUUID = Existing->second.UUID;
			BusyCommand = Existing->second.Command;
			return {};
		}
		if (FindRunningCommand(Serial, BusyUUID, BusyCommand)) {
			return {};
		}
		CommandReservations_.emplace(Serial, ReservedCommand{UUID, Command});
		return CommandReservation(*this, Serial);
	}

	CommandManager::CommandReservation CommandManager::ReserveNewUpgrade(
		const std::string &SerialNumber, const std::string &UUID, bool OnlineOnly,
		std::string &BusyUUID, APCommands::Commands &BusyCommand) {
		// The scheduler reserves an existing command directly so it can retry its own UUID.
		auto Reservation = ReserveCommand(SerialNumber, UUID, APCommands::Commands::upgrade, BusyUUID, BusyCommand);
		if (!Reservation || !StorageService()->GetUnresolvedUpgradeUUID(SerialNumber, OnlineOnly, BusyUUID)) {
			return {};
		}
		if (!BusyUUID.empty()) {
			BusyCommand = APCommands::Commands::upgrade;
			return {};
		}
		return Reservation;
	}

	bool CommandManager::FindRunningCommand(std::uint64_t SerialNumber, std::string &UUID,
											 APCommands::Commands &Command) const {
		for (const auto &[Id, Request] : OutStandingRequests_) {
			if (Request.SerialNumber == SerialNumber) {
				UUID = Request.UUID;
				Command = Request.Command;
				return true;
			}
		}
		return false;
	}

	bool CommandManager::CompleteOnlineOnlyReply(std::uint64_t SerialNumber, const objtype_t &Reply) {
		const auto ID = Reply->get(uCentralProtocol::ID);
		if (!ID.isInteger() || ID.isBoolean() || (ID.isSigned() && ID.convert<std::int64_t>() < 0)) {
			return false;
		}
		std::lock_guard Lock(OnlineOnlyMutex_);
		auto Request = OnlineOnlyReplies_.find(ID.convert<std::uint64_t>());
		if (Request == OnlineOnlyReplies_.end() || Request->second.SerialNumber != SerialNumber) {
			return false;
		}
		if (!Request->second.Received) {
			Request->second.Promise->set_value(Reply);
			Request->second.Received = true;
		}
		return true;
	}

	void CommandManager::RemoveOnlineOnlyReply(std::uint64_t ID) {
		std::lock_guard Lock(OnlineOnlyMutex_);
		OnlineOnlyReplies_.erase(ID);
	}

	bool CommandManager::ValidUpgradeURI(const Poco::Dynamic::Var &Value) {
		if (!Value.isString()) {
			return false;
		}
		const auto &Text = Value.extract<std::string>();
		if (std::any_of(Text.begin(), Text.end(), [](unsigned char C) { return C <= 0x20 || C == 0x7f; })) {
			return false;
		}
		try {
			const Poco::URI URI(Text);
			if (URI.getScheme() == "http" || URI.getScheme() == "https") {
				return !URI.getHost().empty();
			}
			return !URI.getScheme().empty() && (!URI.getHost().empty() || !URI.getPath().empty());
		} catch (const Poco::Exception &) {
			return false;
		}
	}

	static Poco::JSON::Object::Ptr ParseUpgradeParameters(const GWObjects::CommandDetails &Command) {
		try {
			Poco::JSON::Parser Parser;
			auto Params = Parser.parse(Command.Details).extract<Poco::JSON::Object::Ptr>();
			if (!Params || !CommandManager::ValidUpgradeURI(Params->get(uCentralProtocol::URI))) {
				return {};
			}
			const auto Serial = Params->get(uCentralProtocol::SERIAL);
			if (!Serial.isString() || Serial.extract<std::string>() != Command.SerialNumber) {
				return {};
			}
			return Params;
		} catch (const Poco::Exception &) {
			// Parser diagnostics can contain the firmware URL and its query parameters.
			return {};
		}
	}

	static void HandleSchedulerException(GWObjects::CommandDetails &Command, Poco::Logger &Logger,
										 const Poco::Exception *Error = nullptr) {
		if (Command.Command == uCentralProtocol::UPGRADE) {
			// A claimed attempt may have reached the AP. Keep its persisted state.
			poco_warning(Logger, fmt::format("{}: Upgrade processing failed.", Command.UUID));
			return;
		}
		poco_debug(Logger, fmt::format("{}: Serial={} Command={} Failed.", Command.UUID,
									   Command.SerialNumber, Command.Command));
		if (Error) {
			Logger.log(*Error);
		}
		StorageService()->SetCommandExecuted(Command.UUID);
	}

	void CommandManager::onCommandRunnerTimer([[maybe_unused]] Poco::Timer &timer) {
		Utils::SetThreadName("cmd:schdlr");
		Poco::Logger &MyLogger = Poco::Logger::get("CMD-MGR-SCHEDULER");

		poco_trace(MyLogger, "Scheduler starting.");

		try {

			StorageService()->RemovedExpiredCommands();
			StorageService()->RemoveTimedOutCommands();

			std::uint64_t offset = 0;
			bool Done = false;
			while (!Done) {
				std::vector<GWObjects::CommandDetails> Commands;
				if (StorageService()->GetReadyToExecuteCommands(offset, 200, Commands)) {
					if(Commands.empty()) {
						Done=true;
						continue;
					}
					poco_trace(MyLogger, fmt::format("Scheduler about to process {} commands.",
													 Commands.size()));
					for (auto &Cmd : Commands) {
						if (!Running_) {
							poco_warning(MyLogger,
										 "Scheduler quitting because service is stopping.");
							break;
						}
						poco_trace(MyLogger,
								   fmt::format("{}: Serial={} Command={} Starting processing.",
											   Cmd.UUID, Cmd.SerialNumber, Cmd.Command));
						try {

							//	Skip an already running command
							if (IsCommandRunning(Cmd.UUID)) {
								continue;
							}

							auto now = Utils::Now();
							// 2 hour timeout for commands
							if ((now - Cmd.Submitted) > commandTimeOut_) {
								poco_information(
									MyLogger, fmt::format("{}: Serial={} Command={} has expired.",
														  Cmd.UUID, Cmd.SerialNumber, Cmd.Command));
								if (Cmd.Command != uCentralProtocol::CONFIGURE) {
									StorageService()->SetCommandTimedOut(Cmd.UUID);
								}
								continue;
							}

							auto SerialNumberInt = Utils::SerialNumberToInt(Cmd.SerialNumber);
							if (!GetAPServer()->Connected(SerialNumberInt)) {
								poco_trace(
									MyLogger,
									fmt::format("{}: Serial={} Command={} Device is not connected.",
												Cmd.UUID, Cmd.SerialNumber, Cmd.Command));
								StorageService()->SetCommandLastTry(Cmd.UUID);
								continue;
							}

							std::string ExecutingUUID;
							APCommands::Commands ExecutingCommand = APCommands::Commands::unknown;
							const auto Command = APCommands::to_apcommand(Cmd.Command.c_str());
							auto Reservation = ReserveCommand(Cmd.SerialNumber, Cmd.UUID, Command,
															  ExecutingUUID, ExecutingCommand);
							if (!Reservation) {
								poco_trace(
									MyLogger,
									fmt::format("{}: Serial={} Command={} Device is already busy "
												"with command {} (Command={}).",
												Cmd.UUID, Cmd.SerialNumber, Cmd.Command,
												ExecutingUUID,
												APCommands::to_string(ExecutingCommand)));
								continue;
							}
							if (Command == APCommands::Commands::upgrade || Command == APCommands::Commands::configure) {
								// The scheduler's batch may predate cancellation or another dispatch.
								GWObjects::CommandDetails Current;
								if (!StorageService()->GetCommand(Cmd.UUID, Current) || Current.Executed ||
									Current.Completed || Current.RunAt > now) {
									continue;
								}
								Cmd = std::move(Current);
							}

							bool Sent;
							poco_information(
								MyLogger,
								fmt::format("{}: Serial={} Command={} Preparing execution.",
											Cmd.UUID, Cmd.SerialNumber, Cmd.Command));
							Poco::JSON::Object::Ptr Params;
							if (Command == APCommands::Commands::upgrade) {
								Params = ParseUpgradeParameters(Cmd);
								if (!StorageService()->PrepareUpgradeDispatch(Cmd, !Params.isNull())) {
									continue;
								}
							} else {
								Poco::JSON::Parser Parser;
								Params = Parser.parse(Cmd.Details).extract<Poco::JSON::Object::Ptr>();
							}
							if (Command == APCommands::Commands::configure) {
								if (StorageService()->StartConfigureDispatch(Cmd.UUID)) {
									PostCommandDisk(Next_RPC_ID(), Command, Cmd.SerialNumber, Cmd.Command,
													*Params, Cmd.UUID, Sent);
									if (Sent) {
										StorageService()->MarkConfigureSent(Cmd.UUID);
									}
								}
								continue;
							}
							PostCommandDisk(Next_RPC_ID(), Command, Cmd.SerialNumber, Cmd.Command,
											*Params, Cmd.UUID, Sent);
							if (Sent) {
								StorageService()->SetCommandExecuted(Cmd.UUID);
								poco_debug(MyLogger,
										   fmt::format("{}: Serial={} Command={} Sent.", Cmd.UUID,
													   Cmd.SerialNumber, Cmd.Command));
							} else {
								poco_debug(
									MyLogger,
									fmt::format("{}: Serial={} Command={} Re-queued command.",
												Cmd.UUID, Cmd.SerialNumber, Cmd.Command));
								if (Command == APCommands::Commands::upgrade) {
									StorageService()->RetryUpgradeDispatch(Cmd.UUID);
								} else {
									StorageService()->SetCommandLastTry(Cmd.UUID);
								}
							}
						} catch (const Poco::Exception &E) {
							HandleSchedulerException(Cmd, MyLogger, &E);
						} catch (...) {
							HandleSchedulerException(Cmd, MyLogger);
						}
					}
					offset += Commands.size();
				} else {
					Done=true;
					continue;
				}
			}
		}
		catch (Poco::Exception &E) {
			MyLogger.log(E);
		}
		catch (...) {
			poco_warning(MyLogger, "Exception during command processing.");
		}
		poco_trace(MyLogger, "Scheduler done.");
	}

	std::shared_ptr<CommandManager::promise_type_t> CommandManager::PostCommand(
		uint64_t RPC_ID, APCommands::Commands Command, const std::string &SerialNumber,
		const std::string &CommandStr, const Poco::JSON::Object &Params, const std::string &UUID,
		bool oneway_rpc, [[maybe_unused]] bool disk_only, bool &Sent, bool rpc, bool Deferred,
		std::chrono::milliseconds WaitTimeInMs, bool OnlineOnly, bool StrictConfigure) {

		auto SerialNumberInt = Utils::SerialNumberToInt(SerialNumber);
		Sent = false;

		std::stringstream ToSend;

		CommandInfo CInfo;
		CInfo.Id = oneway_rpc ? 1 : RPC_ID;
		CInfo.SerialNumber = SerialNumberInt;
		CInfo.Command = Command;
		CInfo.Deferred = Deferred;
		CInfo.StrictConfigure = StrictConfigure;
		CInfo.UUID = UUID;
		if (Command == APCommands::Commands::configure && Params.has(uCentralProtocol::UUID)) {
			CInfo.ConfigurationUUID = Params.getValue<std::uint64_t>(uCentralProtocol::UUID);
		}
		if (Command == APCommands::Commands::script && Deferred) {
			CInfo.State = 2;
		} else {
			CInfo.State = 1;
		}

		Poco::JSON::Object CompleteRPC;
		CompleteRPC.set(uCentralProtocol::JSONRPC, uCentralProtocol::JSONRPC_VERSION);
		CompleteRPC.set(uCentralProtocol::ID, RPC_ID);
		CompleteRPC.set(uCentralProtocol::METHOD, CommandStr);
		CompleteRPC.set(uCentralProtocol::PARAMS, Params);
		Poco::JSON::Stringifier::stringify(CompleteRPC, ToSend);
		CInfo.rpc_entry = rpc ? std::make_shared<CommandManager::promise_type_t>() : nullptr;

		poco_debug(Logger(), fmt::format("{}: Sending command {} to {}. ID: {}", UUID, CommandStr,
										 SerialNumber, RPC_ID));
		//	Do not change the order. It is possible that an RPC completes before it is entered in
		// the map. So we insert it 	first, even if we may need to remove it later upon failure.
		if (OnlineOnly) {
			std::lock_guard Lock(OnlineOnlyMutex_);
			OnlineOnlyReplies_.emplace(RPC_ID, OnlineOnlyReply{SerialNumberInt, CInfo.rpc_entry});
		} else if (!oneway_rpc) {
			std::lock_guard Lock(LocalMutex_);
			OutStandingRequests_[RPC_ID] = CInfo;
		}
		if (GetAPServer()->SendFrame(SerialNumber, ToSend.str(), WaitTimeInMs)) {
			poco_debug(Logger(), fmt::format("{}: Sent command. ID: {}", UUID, RPC_ID));
			Sent = true;
			return CInfo.rpc_entry;
		} else if (OnlineOnly) {
			std::lock_guard Lock(OnlineOnlyMutex_);
			auto Request = OnlineOnlyReplies_.find(RPC_ID);
			if (Request != OnlineOnlyReplies_.end() && Request->second.Received) {
				Sent = true;
				return CInfo.rpc_entry;
			}
			OnlineOnlyReplies_.erase(RPC_ID);
		} else if (!oneway_rpc) {
			std::lock_guard Lock(LocalMutex_);
			OutStandingRequests_.erase(RPC_ID);
		}

		poco_warning(Logger(), fmt::format("{}: Failed to send command. ID: {}", UUID, RPC_ID));
		return nullptr;
	}

	bool CommandManager::FireAndForget(const std::string &SerialNumber, const std::string &Method, const Poco::JSON::Object &Params) {
		Poco::JSON::Object CompleteRPC;
		CompleteRPC.set(uCentralProtocol::JSONRPC, uCentralProtocol::JSONRPC_VERSION);
		CompleteRPC.set(uCentralProtocol::ID, 0);
		CompleteRPC.set(uCentralProtocol::METHOD, Method);
		CompleteRPC.set(uCentralProtocol::PARAMS, Params);
		std::stringstream ToSend;
		CompleteRPC.stringify(ToSend);
		poco_debug(Logger(), fmt::format("{}: Fire and forget command {}.", SerialNumber, Method));
		return GetAPServer()->SendFrame(SerialNumber, ToSend.str())>0;
	}
} // namespace OpenWifi
