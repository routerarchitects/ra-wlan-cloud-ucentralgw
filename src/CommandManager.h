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

#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <utility>

#include "Poco/JSON/Object.h"
#include "Poco/Net/HTTPServerRequest.h"
#include "Poco/Net/HTTPServerResponse.h"
#include "Poco/Notification.h"
#include "Poco/NotificationQueue.h"
#include "Poco/Timer.h"

#include "fmt/format.h"
#include "framework/SubSystemServer.h"

#include "ConfigureOutcomeEvaluator.h"
#include "RESTObjects/RESTAPI_GWobjects.h"

namespace OpenWifi {

	class RPCResponseNotification : public Poco::Notification {
	  public:
		RPCResponseNotification(std::uint64_t ser, Poco::JSON::Object::Ptr pl)
			: SerialNumber_(ser), Payload_(std::move(pl)) {}
		std::uint64_t SerialNumber_;
		Poco::JSON::Object::Ptr Payload_;
	};

	class CommandManager : public SubSystemServer, Poco::Runnable {
	  public:
		using objtype_t = Poco::JSON::Object::Ptr;
		using promise_type_t = std::promise<objtype_t>;

		class CommandReservation {
		  public:
			CommandReservation() = default;
			~CommandReservation();
			CommandReservation(const CommandReservation &) = delete;
			CommandReservation &operator=(const CommandReservation &) = delete;
			CommandReservation(CommandReservation &&Other) noexcept
				: Manager_(std::exchange(Other.Manager_, nullptr)), Serial_(Other.Serial_) {}
			CommandReservation &operator=(CommandReservation &&) = delete;
			explicit operator bool() const { return Manager_ != nullptr; }

		  private:
			friend class CommandManager;
			CommandReservation(CommandManager &Manager, std::uint64_t Serial)
				: Manager_(&Manager), Serial_(Serial) {}

			CommandManager *Manager_ = nullptr;
			std::uint64_t Serial_ = 0;
		};

		[[nodiscard]] CommandReservation ReserveCommand(const std::string &SerialNumber,
			const std::string &UUID, APCommands::Commands Command, std::string &BusyUUID,
			APCommands::Commands &BusyCommand);
		[[nodiscard]] CommandReservation ReserveNewUpgrade(const std::string &SerialNumber,
			const std::string &UUID, bool OnlineOnly, std::string &BusyUUID, APCommands::Commands &BusyCommand);
		static bool ValidUpgradeURI(const Poco::Dynamic::Var &Value);

		struct CommandInfo {
			std::uint64_t Id = 0;
			std::uint64_t SerialNumber = 0;
			APCommands::Commands Command;
			std::string UUID;
			std::uint64_t State = 1;
			std::uint64_t ConfigurationUUID = 0;
			std::chrono::time_point<std::chrono::high_resolution_clock> submitted =
				std::chrono::high_resolution_clock::now();
			std::shared_ptr<promise_type_t> rpc_entry;
			bool Deferred = false;
			bool StrictConfigure = false;
		};

		struct RPCResponse {
			std::uint64_t serialNumber;
			Poco::JSON::Object::Ptr payload;

			explicit RPCResponse(std::uint64_t ser, Poco::JSON::Object::Ptr pl)
				: serialNumber(ser), payload(std::move(pl)) {}
		};

		int Start() override;
		void Stop() override;
		void WakeUp();
		inline void PostCommandResult(const std::string &SerialNumber,
									  Poco::JSON::Object::Ptr Obj) {
			ResponseQueue_.enqueueNotification(new RPCResponseNotification(
				Utils::SerialNumberToInt(SerialNumber), std::move(Obj)));
		}

		std::shared_ptr<promise_type_t> PostCommandOneWayDisk(uint64_t RPC_ID,
															  APCommands::Commands Command,
															  const std::string &SerialNumber,
															  const std::string &Method,
															  const Poco::JSON::Object &Params,
															  const std::string &UUID, bool &Sent) {
			return PostCommand(RPC_ID, Command, SerialNumber, Method, Params, UUID, true, true,
							   Sent, false);
		}

		std::shared_ptr<promise_type_t>
		PostCommandDisk(uint64_t RPC_ID, APCommands::Commands Command,
						const std::string &SerialNumber, const std::string &Method,
						const Poco::JSON::Object &Params, const std::string &UUID, bool &Sent) {
			return PostCommand(RPC_ID, Command, SerialNumber, Method, Params, UUID, false, true,
							   Sent, false);
		}

		std::shared_ptr<promise_type_t>
		PostCommand(uint64_t RPC_ID, APCommands::Commands Command, const std::string &SerialNumber,
					const std::string &Method, const Poco::JSON::Object &Params,
					const std::string &UUID, bool &Sent, bool rpc, bool Deferred,
					std::chrono::milliseconds WaitTimeInMs = std::chrono::milliseconds{30000},
					bool OnlineOnly = false, bool StrictConfigure = false) {
			return PostCommand(RPC_ID, Command, SerialNumber, Method, Params, UUID, false, false,
							   Sent, rpc, Deferred, WaitTimeInMs, OnlineOnly, StrictConfigure);
		}

		std::shared_ptr<promise_type_t>
		PostCommandOneWay(uint64_t RPC_ID, APCommands::Commands Command,
						  const std::string &SerialNumber, const std::string &Method,
						  const Poco::JSON::Object &Params, const std::string &UUID, bool &Sent) {
			return PostCommand(RPC_ID, Command, SerialNumber, Method, Params, UUID, true, false,
							   Sent, false);
		}

		bool IsCommandRunning(const std::string &C);

		void run() override;

		static auto instance() {
			static auto instance_ = new CommandManager;
			return instance_;
		}

		inline bool Running() const { return Running_; }
		void onJanitorTimer(Poco::Timer &timer);
		void onCommandRunnerTimer(Poco::Timer &timer);
		inline uint64_t Next_RPC_ID() { return ++Id_; }

		void RemovePendingCommand(std::uint64_t Id) {
			std::unique_lock Lock(LocalMutex_);
			OutStandingRequests_.erase(Id);
		}

		bool CompleteOnlineOnlyReply(std::uint64_t SerialNumber, const objtype_t &Reply);
		void RemoveOnlineOnlyReply(std::uint64_t ID);

		inline void ClearQueue(std::uint64_t SerialNumber) {
			std::lock_guard Lock(LocalMutex_);
			for (auto Request = OutStandingRequests_.begin();
				 Request != OutStandingRequests_.end();) {
				if (Request->second.SerialNumber == SerialNumber)
					Request = OutStandingRequests_.erase(Request);
				else
					++Request;
			}
		}

		inline void RemoveCommand(const std::string &UUID) {
			std::lock_guard Lock(LocalMutex_);
			for (const auto &[Id, Cmd] : OutStandingRequests_) {
				if (Cmd.UUID == UUID) {
					OutStandingRequests_.erase(Id);
					return;
				}
			}
		}

		inline auto CommandTimeout() const { return commandTimeOut_; }
		inline auto CommandRetry() const { return commandRetry_; }

		bool FireAndForget(const std::string &SerialNumber, const std::string &Method,
						   const Poco::JSON::Object &Params);

		void SetConfigureResolveHookForTest(std::function<void()> Hook) {
			std::lock_guard Lock(TestHookMutex_);
			OnBeforeConfigureResolveForTest_ = std::move(Hook);
			UpdateHasTestHooksLocked();
		}
		void SetConfigureKafkaHookForTest(std::function<void()> Hook) {
			std::lock_guard Lock(TestHookMutex_);
			OnBeforeConfigureKafkaForTest_ = std::move(Hook);
			UpdateHasTestHooksLocked();
		}
		void SetConfigureKafkaCompleteHookForTest(
			std::function<void(const std::string &)> Hook) {
			std::lock_guard Lock(TestHookMutex_);
			OnAfterConfigureKafkaForTest_ = std::move(Hook);
			UpdateHasTestHooksLocked();
		}
		void SetReserveHookForTest(std::function<void(const std::string &)> Hook) {
			std::lock_guard Lock(TestHookMutex_);
			OnBeforeReserveForTest_ = std::move(Hook);
			UpdateHasTestHooksLocked();
		}
		[[nodiscard]] bool IsLockedForTest() const {
			std::unique_lock Lock(LocalMutex_, std::try_to_lock);
			return !Lock.owns_lock();
		}
	  private:
		struct ReservedCommand {
			std::string UUID;
			APCommands::Commands Command;
		};

		struct OnlineOnlyReply {
			std::uint64_t SerialNumber;
			std::shared_ptr<promise_type_t> Promise;
			bool Received = false;
		};

		mutable std::mutex LocalMutex_;
		std::atomic_bool Running_ = false;
		Poco::Thread ManagerThread;
		std::atomic_uint64_t Id_ = 3; //	do not start @1. We ignore ID=1 & 0 is illegal..
		std::map<std::uint64_t, CommandInfo> OutStandingRequests_;
		std::map<std::uint64_t, ReservedCommand> CommandReservations_;
		// The HTTP waiter owns these entries and their acknowledgement deadline.
		std::mutex OnlineOnlyMutex_;
		std::map<std::uint64_t, OnlineOnlyReply> OnlineOnlyReplies_;
		Poco::Timer JanitorTimer_;
		std::unique_ptr<Poco::TimerCallback<CommandManager>> JanitorCallback_;
		Poco::Timer CommandRunnerTimer_;
		std::unique_ptr<Poco::TimerCallback<CommandManager>> CommandRunnerCallback_;
		Poco::NotificationQueue ResponseQueue_;
		std::uint64_t commandTimeOut_ = 0;
		std::uint64_t commandRetry_ = 0;
		std::uint64_t janitorInterval_ = 0;
		std::uint64_t queueInterval_ = 0;

		std::shared_ptr<promise_type_t>
		PostCommand(uint64_t RPCID, APCommands::Commands Command, const std::string &SerialNumber,
					const std::string &Method, const Poco::JSON::Object &Params,
					const std::string &UUID, bool oneway_rpc, bool disk_only, bool &Sent,
					bool rpc_call, bool Deferred = false,
					std::chrono::milliseconds WaitTimeInMs = std::chrono::milliseconds{30000},
					bool OnlineOnly = false, bool StrictConfigure = false);

		bool FindRunningCommand(std::uint64_t SerialNumber, std::string &UUID,
								APCommands::Commands &Command) const;

		struct PendingConfigureKafkaOutcome {
			bool ShouldEmit = false;
			std::string SerialNumber;
			std::uint64_t Timestamp = 0;
			std::string CommandUUID;
			std::uint64_t ConfigurationUUID = 0;
			ConfigureOutcomeDecision Decision;
			Poco::JSON::Object::Ptr Config;
		};

		mutable std::mutex TestHookMutex_;
		std::atomic_bool HasTestHooks_{false};
		std::function<void()> OnBeforeConfigureResolveForTest_;
		std::function<void()> OnBeforeConfigureKafkaForTest_;
		std::function<void(const std::string &)> OnAfterConfigureKafkaForTest_;
		std::function<void(const std::string &)> OnBeforeReserveForTest_;

		void UpdateHasTestHooksLocked() {
			HasTestHooks_.store(static_cast<bool>(OnBeforeConfigureResolveForTest_) ||
									static_cast<bool>(OnBeforeConfigureKafkaForTest_) ||
									static_cast<bool>(OnAfterConfigureKafkaForTest_) ||
									static_cast<bool>(OnBeforeReserveForTest_),
								std::memory_order_release);
		}

		bool CompleteScriptCommand(CommandInfo &Command, const Poco::JSON::Object::Ptr &Payload,
								   std::chrono::duration<double, std::milli> rpc_execution_time);
		bool CompleteTelemetryCommand(CommandInfo &Command, const Poco::JSON::Object::Ptr &Payload,
									  std::chrono::duration<double, std::milli> rpc_execution_time);
		bool CompleteConfigureCommand(const CommandInfo &Command,
									  const Poco::JSON::Object::Ptr &Payload,
									  std::chrono::duration<double, std::milli> rpc_execution_time,
									  PendingConfigureKafkaOutcome &PendingKafka);

		CommandManager() noexcept
			: SubSystemServer("CommandManager", "CMD-MGR", "command.manager") {}
	};

	inline auto CommandManager() { return CommandManager::instance(); }

} // namespace OpenWifi
