/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2026 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */

#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "Poco/Channel.h"
#include "Poco/Data/Session.h"
#include "Poco/Event.h"
#include "Poco/JSON/Parser.h"
#include "Poco/Message.h"
#include "Poco/Process.h"
#include "Poco/TemporaryFile.h"
#include "Poco/Thread.h"
#include "Poco/URI.h"

#include "AP_KAFKA_Server.h"
#include "AP_ServerProvider.h"
#include "CommandManager.h"
#include "ConfigurationCache.h"
#include "Daemon.h"
#include "GWKafkaEvents.h"
#include "RESTAPI/RESTAPI_RPC.h"
#include "RESTAPI/RESTAPI_command.h"
#include "framework/ConfigurationValidator.h"
#include "RESTAPI/RESTAPI_commands.h"
#include "RESTAPI/RESTAPI_device_commandHandler.h"
#include "StorageService.h"
#include "mock_http.h"

using namespace OpenWifi;

namespace {

	const std::string OnlineOnly = R"(,"onlineOnly":true)";
	const std::string Ack = R"({"result":{"status":{"error":0,"text":"ok"}}})";
	constexpr auto OK = Poco::Net::HTTPResponse::HTTP_OK;
	constexpr auto BadRequest = Poco::Net::HTTPResponse::HTTP_BAD_REQUEST;
	using namespace std::chrono_literals;

	void Check(bool condition, const std::string &message) {
		if (!condition) {
			throw std::runtime_error(message);
		}
	}

	Poco::JSON::Object::Ptr Parse(const std::string &json) {
		Poco::JSON::Parser parser;
		return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
	}

	struct Frame {
		Poco::JSON::Object::Ptr payload;
		std::uint64_t sent;
		std::chrono::milliseconds acknowledgementWait;
	};

	std::string ConfigureReply(const Frame &frame, int error = 0, const std::string &text = "ok") {
		const auto params = frame.payload->getObject("params");
		const auto serial = params->getValue<std::string>("serial");
		const auto uuid = params->getValue<std::uint64_t>("uuid");
		Poco::JSON::Object reply;
		Poco::JSON::Object result;
		Poco::JSON::Object status;
		status.set("error", error);
		status.set("text", text);
		result.set("serial", serial);
		result.set("uuid", uuid);
		result.set("status", status);
		reply.set("result", result);
		std::ostringstream os;
		reply.stringify(os);
		return os.str();
	}

	class TestConnection : public AP_Connection {
	  public:
		enum class FirstSend { Confirm, Hold, Disconnect, ReplyBeforeSendFailure, ThrowAfterWrite, Manual };

		TestConnection(const std::string &serial, AP_Server &server, FirstSend action, std::string reply)
			: AP_Connection(Poco::Logger::root(), nullptr, Utils::SerialNumberToInt(serial)),
			  Server_(server), Action_(action), Reply_(std::move(reply)) {
			SerialNumber_ = serial;
			SerialNumberInt_ = Utils::SerialNumberToInt(serial);
			State_.Connected = true;
		}

		void Start() override {}
		void EndConnection() override {}
		bool ValidatedDevice() override { return true; }
		void ProcessIncomingFrame() override {}

		bool Send(const std::string &payload, std::chrono::milliseconds acknowledgementWait) override {
			const Frame frame{Parse(payload), Utils::Now(), acknowledgementWait};
			bool first;
			{
				std::lock_guard lock(Mutex_);
				first = Frames_.empty();
				Frames_.push_back(frame);
			}
			Ready_.notify_all();
			if (first && Action_ == FirstSend::ThrowAfterWrite) {
				throw Poco::IOException("Simulated loss of send confirmation");
			}
			if (first && Action_ == FirstSend::Disconnect) {
				Disconnect();
				return false;
			}
			if (first && Action_ == FirstSend::Hold && !Release_.tryWait(5000)) {
				return false;
			}
			if (Action_ == FirstSend::Manual) {
				return true;
			}
			const auto &reply = first ? Reply_ : Ack;
			if (!reply.empty()) {
				Respond(frame, reply);
			}
			return !first || Action_ != FirstSend::ReplyBeforeSendFailure;
		}

		void Respond(const Frame &frame, const std::string &payload = Ack) {
			const auto effectivePayload =
				(payload == Ack && frame.payload &&
				 frame.payload->getValue<std::string>("method") == "configure")
					? ConfigureReply(frame)
					: payload;
			auto reply = Parse(effectivePayload);
			reply->set("jsonrpc", "2.0");
			reply->set("id", frame.payload->getValue<std::uint64_t>("id"));
			std::ostringstream framePayload;
			reply->stringify(framePayload);
			ProcessWebSocketPayload(framePayload.str());
		}

		void ReportConnect(std::uint64_t configuration) {
			Report("connect", configuration, R"(,"firmware":"test-firmware","capabilities":{"platform":"ap"})");
		}

		void ReportState(std::uint64_t configuration) {
			Report("state", configuration, R"(,"state":{"unit":{"uptime":42}})");
		}

		void Disconnect() {
			if (&Server_ != AP_KAFKA_Server()) {
				Server_.EndSession(State_.sessionId, SerialNumberInt_);
			} else {
				State_.Connected = false;
			}
		}
		void Release() { Release_.set(); }

		Frame WaitForFrame(std::size_t index = 0) {
			std::unique_lock lock(Mutex_);
			Check(Ready_.wait_for(lock, 5s, [&] { return Frames_.size() > index; }),
				  "device did not receive the expected frame for " + SerialNumber_);
			return Frames_[index];
		}

		std::size_t FrameCount() {
			std::lock_guard lock(Mutex_);
			return Frames_.size();
		}

	  private:
		void Report(const std::string &method, std::uint64_t configuration, const std::string &params) {
			if (!DbSession_) {
				DbSession_ = std::make_shared<LockedDbSession>();
			}
			ProcessWebSocketPayload(R"({"jsonrpc":"2.0","method":")" + method +
									R"(","params":{"serial":")" + SerialNumber_ +
									R"(","uuid":)" + std::to_string(configuration) + params + "}}");
		}

		AP_Server &Server_;
		FirstSend Action_;
		std::string Reply_;
		std::mutex Mutex_;
		std::condition_variable Ready_;
		std::vector<Frame> Frames_;
		Poco::Event Release_;
	};

	using Send = TestConnection::FirstSend;

	class Worker : private Poco::Runnable {
	  public:
		explicit Worker(std::function<void()> callback)
			: Work_(std::move(callback)), Result_(Work_.get_future()) {
			Thread_.start(*this);
		}

		~Worker() override {
			if (!Joined_) {
				try {
					Thread_.join();
				} catch (...) {
				}
			}
		}

		void Finish() {
			if (!Joined_) {
				Joined_ = true;
				Thread_.join();
			}
			Result_.get();
		}

	  private:
		void run() override { Work_(); }

		std::packaged_task<void()> Work_;
		std::future<void> Result_;
		Poco::Thread Thread_;
		bool Joined_ = false;
	};

	class PauseAtLog {
		class PauseChannel final : public Poco::Channel {
		  public:
			explicit PauseChannel(std::string message) : Message_(std::move(message)) {}

			void log(const Poco::Message &message) override {
				if (message.getText().find(Message_) != std::string::npos) {
					Reached_.set();
					Check(Continue_.tryWait(5000), "test did not resume the paused command");
				}
			}

			Poco::Event Reached_;
			Poco::Event Continue_;

		  private:
			std::string Message_;
		};

	  public:
		PauseAtLog(Poco::Logger &logger, std::string message)
			: Logger_(logger), PreviousChannel_(logger.getChannel()), PreviousLevel_(logger.getLevel()),
			  Channel_(new PauseChannel(std::move(message))) {
			Logger_.setChannel(Channel_);
			Logger_.setLevel(Poco::Message::PRIO_TRACE);
		}

		~PauseAtLog() {
			Logger_.setChannel(PreviousChannel_);
			Logger_.setLevel(PreviousLevel_);
		}

		void Wait() { Check(Channel_->Reached_.tryWait(5000), "command did not reach the pause"); }
		void Resume() { Channel_->Continue_.set(); }

	  private:
		Poco::Logger &Logger_;
		Poco::Channel::Ptr PreviousChannel_;
		int PreviousLevel_;
		Poco::AutoPtr<PauseChannel> Channel_;
	};

	class Gateway {
	  public:
		Gateway() {
			Check(StorageService()->Start() == 0, "could not start SQLite storage");
			Check(CommandManager()->Start() == 0, "could not start the command manager");
			const auto deadline = std::chrono::steady_clock::now() + 5s;
			while (!CommandManager()->Running()) {
				Check(std::chrono::steady_clock::now() < deadline, "command manager did not start");
				Poco::Thread::sleep(10);
			}
		}

		std::shared_ptr<TestConnection> Connect(const std::string &serial, Send action = Send::Confirm,
												const std::string &reply = Ack,
												std::optional<std::uint64_t> configuration = std::nullopt) {
			auto &server = *GetAPServer();
			const auto id = Utils::SerialNumberToInt(serial);
			auto connection = std::make_shared<TestConnection>(serial, server, action, reply);
			Connections_.push_back(connection);
			server.AddConnection(connection);
			if (configuration) {
				connection->ReportConnect(*configuration);
			} else {
				server.StartSession(id, id);
			}
			return connection;
		}

		~Gateway() {
			CommandManager()->Stop();
			for (const auto &connection : Connections_) {
				connection->Disconnect();
			}
			Connections_.clear();
			StorageService()->Stop();
		}

	  private:
		std::vector<std::shared_ptr<TestConnection>> Connections_;
	};

	class ScopedAPServer {
	  public:
		explicit ScopedAPServer(AP_Server *server) : Previous_(GetAPServer()) {
			AP_ServerProvider::Register(server);
		}
		~ScopedAPServer() { AP_ServerProvider::Register(Previous_); }

	  private:
		AP_Server *Previous_;
	};

	void CreateDevice(const std::string &serial, bool requiresSignature = false) {
		GWObjects::Device device;
		device.SerialNumber = serial;
		device.Configuration = R"({"uuid":1})";
		device.restrictionDetails.upgrade = requiresSignature;
		device.restrictionDetails.key_info.vendor = "unknown-test-vendor";
		Check(StorageService()->CreateDevice(device), "could not create test device " + serial);
	}

	GWObjects::Device DeviceRecord(const std::string &serial) {
		GWObjects::Device device;
		Check(StorageService()->GetDevice(serial, device), "could not read test device " + serial);
		return device;
	}

	void RunScheduler() {
		Worker scheduler([] {
			Poco::Timer timer;
			CommandManager()->onCommandRunnerTimer(timer);
		});
		scheduler.Finish();
	}

	struct HttpResponse {
		Poco::Net::HTTPResponse::HTTPStatus status;
		Poco::JSON::Object::Ptr body;
	};

	HttpResponse Post(const std::string &serial, const std::string &command,
					  const std::string &options, const std::string &query = "",
					  Poco::Logger &logger = Poco::Logger::root()) {
		const auto body = R"({"serialNumber":")" + serial + '"' + options + '}';
		Test::MockHTTPServerResponse response;
		Test::MockHTTPServerRequest request(response, body);
		request.setMethod(Poco::Net::HTTPRequest::HTTP_POST);
		request.setURI("/api/v1/device/" + serial + "/" + command + query);
		request.setContentType("application/json");
		request.setContentLength(body.size());
		request.set("X-API-KEY", Daemon()->Hash());
		request.set("X-INTERNAL-NAME", "mango-fms");

		RESTAPIHandler::BindingMap bindings;
		const auto path = Poco::URI(request.getURI()).getPath();
		Check(RESTAPIHandler::ParseBindings(path, RESTAPI_device_commandHandler::PathName(), bindings),
			  "request must match the device command route");
		RESTAPI_GenericServerAccounting accounting;
		RESTAPI_device_commandHandler handler(bindings, logger, accounting, 1, true);
		if (Poco::Thread::current() != nullptr) {
			handler.handleRequest(request, response);
		} else {
			struct RequestRunner : Poco::Runnable {
				RESTAPI_device_commandHandler &Handler;
				Test::MockHTTPServerRequest &Request;
				Test::MockHTTPServerResponse &Response;
				std::exception_ptr Failure;
				RequestRunner(RESTAPI_device_commandHandler &h, Test::MockHTTPServerRequest &req,
							  Test::MockHTTPServerResponse &res)
					: Handler(h), Request(req), Response(res) {}
				void run() override {
					try {
						Handler.handleRequest(Request, Response);
					} catch (...) {
						Failure = std::current_exception();
					}
				}
			} runner(handler, request, response);
			Poco::Thread thread("test-http-worker");
			thread.start(runner);
			thread.join();
			if (runner.Failure) {
				std::rethrow_exception(runner.Failure);
			}
		}

		const auto payload = response.Body();
		if (response.getStatus() == Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR && payload.empty()) {
			return {response.getStatus(), {}};
		}
		Check(!payload.empty(), command + " for " + serial + " returned an empty HTTP " +
									std::to_string(response.getStatus()) + " response");
		return {response.getStatus(), Parse(payload)};
	}

	HttpResponse Upgrade(const std::string &serial, const std::string &options = "",
						 const std::string &query = "") {
		return Post(serial, "upgrade", R"(,"uri":"https://example.test/firmware.bin")" + options, query);
	}

	std::vector<GWObjects::CommandDetails> CommandHistory(std::string serial) {
		std::vector<GWObjects::CommandDetails> commands;
		Check(StorageService()->GetCommands(serial, 0, 0, 0, 100, commands),
			  "could not read command history");
		return commands;
	}

	std::string ExpectGatewayError(const HttpResponse &response, int code) {
		Check(response.status == BadRequest, "gateway error must return HTTP 400");
		const auto description = response.body->getValue<std::string>("ErrorDescription");
		Check(response.body->getValue<int>("ErrorCode") == 400 &&
				  description.starts_with(std::to_string(code) + ':'),
			  "expected gateway error " + std::to_string(code) + ", received " + description);
		return description;
	}

	GWObjects::CommandDetails CommandRecord(const std::string &uuid) {
		GWObjects::CommandDetails command;
		Check(!uuid.empty() && StorageService()->GetCommand(uuid, command),
			  "command history must contain UUID " + uuid);
		return command;
	}

	void WaitForCommandStatus(const std::string &uuid, const std::string &status) {
		const auto deadline = std::chrono::steady_clock::now() + 5s;
		while (CommandRecord(uuid).Status != status) {
			Check(std::chrono::steady_clock::now() < deadline,
				  "command " + uuid + " did not reach status " + status);
			Poco::Thread::sleep(10);
		}
	}

	std::string When(std::uint64_t when) { return R"(,"when":)" + std::to_string(when); }

	void ExpectLegacyUpgradesBlocked(const std::string &serial, const std::string &uuid) {
		const auto before = CommandRecord(uuid);
		const auto historySize = CommandHistory(serial).size();
		const auto future = When(Utils::Now() + 3600);
		const std::string explicitFalse = R"(,"onlineOnly":false)";
		for (const auto &options : {std::string{}, explicitFalse, future, explicitFalse + future}) {
			const auto result = Post(serial, "upgrade", R"(,"uri":"https://example.test/new.bin")" + options);
			const auto busy = ExpectGatewayError(result, 1145);
			Check(busy.find(uuid) != std::string::npos, "busy error must identify the attempted upgrade");
		}
		const auto after = CommandRecord(uuid);
		Check(CommandHistory(serial).size() == historySize && after.Details == before.Details &&
				  after.Status == before.Status && after.Submitted == before.Submitted && after.RunAt == before.RunAt &&
				  after.Executed == before.Executed && after.Completed == before.Completed && after.lastTry == before.lastTry,
			  "rejected immediate and scheduled upgrades must preserve the original attempt and its retry schedule");
	}

	std::string ExpectPending(const HttpResponse &response, std::uint64_t when) {
		Check(response.status == OK && response.body->getValue<std::string>("status") == "pending",
			  "legacy request must return a pending command");
		const auto uuid = response.body->getValue<std::string>("UUID");
		const auto record = CommandRecord(uuid);
		Check(record.Status == "pending" && record.RunAt == when && record.Executed == 0 &&
				  record.Completed == 0,
			  "legacy pending command must retain its schedule");
		return uuid;
	}

	GWObjects::CommandDetails ExpectUpgradeResult(const HttpResponse &response, const Frame &frame,
												 const std::string &status,
												 std::optional<std::uint64_t> expectedCode = 0,
												 const std::string &expectedText = "") {
		const bool failed = status == "failed";
		Check(response.status == (failed ? BadRequest : OK),
			  "unexpected HTTP status for " + status + " upgrade");
		const auto errorCode = response.body->getValue<std::uint64_t>("errorCode");
		Check(response.body->getValue<std::string>("status") == status &&
				  (expectedCode ? errorCode == *expectedCode : errorCode > 0),
			  "upgrade response must report " + status + " and its error code");
		const auto errorText = failed ? response.body->getValue<std::string>("errorText") : "";
		if (failed) {
			Check(!errorText.empty() && (expectedText.empty() || errorText == expectedText),
				  "upgrade response must include the error details");
		}
		Check(frame.payload->getValue<std::string>("method") == "upgrade" &&
				  frame.payload->getObject("params")->getValue<std::string>("uri") ==
					  "https://example.test/firmware.bin",
			  "device must receive the requested upgrade");
		const auto executed = response.body->getValue<std::uint64_t>("executed");
		const auto completed = response.body->getValue<std::uint64_t>("completed");
		Check(executed >= frame.sent && executed <= frame.sent + 1 && completed >= executed,
			  "upgrade must report its confirmed send and completion timestamps");
		const auto record = CommandRecord(response.body->getValue<std::string>("UUID"));
		Check(record.Status == status && record.ErrorCode == errorCode && record.Executed == executed &&
				  record.Completed == completed && record.RunAt == 0,
			  "history must match the terminal upgrade response");
		if (failed) {
			Check(record.ErrorText == errorText, "history must retain the error details");
		}
		return record;
	}

	void TestOfflineAndLegacyQueue() {
		const std::string serial = "020000000089";
		CreateDevice(serial);
		ExpectGatewayError(Upgrade(serial, OnlineOnly), 1033);
		Check(CommandHistory(serial).empty(), "offline online-only upgrade must leave no record");
		ExpectPending(Upgrade(serial, R"(,"onlineOnly":false)"), 0);
		Check(CommandHistory(serial).size() == 1, "offline legacy upgrade must enter the queue");
	}

	void TestPendingUpgradeTakesPriority(Gateway &gateway) {
		const std::string serial = "020000000090";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		const auto scheduled = Utils::Now() + 3600;
		const auto uuid = ExpectPending(Upgrade(serial, When(scheduled)), scheduled);
		const auto description = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		Check(description.find(uuid) != std::string::npos, "busy error must include the pending UUID");
		const auto history = CommandHistory(serial);
		Check(history.size() == 1 && history.front().UUID == uuid &&
				  history.front().RunAt == scheduled && history.front().Status == "pending" &&
				  connection->FrameCount() == 0,
			  "online-only request must preserve the scheduled upgrade without sending a frame");
		const auto replacement = ExpectPending(Upgrade(serial, R"(,"onlineOnly":false)" + When(scheduled)), scheduled);
		const auto remaining = CommandHistory(serial);
		Check(replacement != uuid && remaining.size() == 1 && remaining.front().UUID == replacement &&
				  connection->FrameCount() == 0, "a legacy schedule may replace an unsent upgrade");
	}

	void TestSentLegacyUpgradeBlocksUntilExpiry(Gateway &gateway) {
		const std::string serial = "020000000110";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);

		GWObjects::CommandDetails legacy;
		legacy.UUID = "556d551c-1bf0-4b61-a854-7d2ac07f0110";
		legacy.SerialNumber = serial;
		legacy.Command = "upgrade";
		legacy.Details = R"({"uri":"https://example.test/legacy.bin","when":0})";
		legacy.Submitted = legacy.Executed = Utils::Now();
		const auto pending = Storage::CommandExecutionType::COMMAND_PENDING;
		Check(StorageService()->AddCommand(legacy.SerialNumber, legacy, pending),
			  "could not seed a sent legacy upgrade awaiting expiry");

		RunScheduler();
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		ExpectLegacyUpgradesBlocked(serial, legacy.UUID);
		const auto beforeExpiry = CommandRecord(legacy.UUID);
		Check(busy.find(legacy.UUID) != std::string::npos && beforeExpiry.Status == "pending" &&
				  beforeExpiry.Executed == legacy.Executed && connection->FrameCount() == 0,
			  "sent legacy upgrade must block online-only admission without being sent again");

		legacy.Submitted -= CommandManager()->CommandTimeout() + 1;
		legacy.Executed = legacy.Submitted;
		Check(StorageService()->AddCommand(legacy.SerialNumber, legacy, pending),
			  "could not age the sent legacy upgrade past command.timeout");
		RunScheduler();
		Check(CommandRecord(legacy.UUID).Status == "timedout" && connection->FrameCount() == 0,
			  "scheduler must time out the legacy record without resending it");

		const auto upgrade = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(upgrade, connection->WaitForFrame(), "completed");
		Check(connection->FrameCount() == 1 && CommandHistory(serial).size() == 2,
			  "online-only upgrade must be admitted after expiry and keep both history entries");
		const auto future = Utils::Now() + 3600;
		ExpectPending(Upgrade(serial, When(future)), future);
	}

	void TestUnsentUpgradeCannotHideAttempt(Gateway &gateway) {
		const std::string serial = "020000000156";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		const auto future = Utils::Now() + 3600;
		const auto queued = ExpectPending(Upgrade(serial, When(future)), future);
		auto attempted = CommandRecord(queued);
		attempted.UUID = MicroServiceCreateUUID();
		attempted.Submitted += 1;
		attempted.Executed = attempted.Submitted;
		attempted.RunAt = 0;
		Check(StorageService()->AddCommand(attempted.SerialNumber, attempted,
										   Storage::CommandExecutionType::COMMAND_PENDING, true),
			  "could not seed an attempted upgrade after an older unsent one");
		ExpectLegacyUpgradesBlocked(serial, attempted.UUID);
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		Check(busy.find(queued) != std::string::npos && CommandRecord(queued).RunAt == future &&
				  connection->FrameCount() == 0, "each mode must select its earliest blocking UUID");
	}

	void TestUpgradeLookupFailure(Gateway &gateway, const std::string &dbPath) {
		const std::string serial = "020000000157";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		Poco::Data::Session session("SQLite", dbPath);
		session << "ALTER TABLE CommandList RENAME TO UnavailableCommandList", Poco::Data::Keywords::now;
		for (const auto &options : {std::string{}, When(Utils::Now() + 3600), OnlineOnly}) {
			Check(Upgrade(serial, options).status == Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR,
				  "an upgrade lookup failure must return HTTP 500");
		}
		session << "ALTER TABLE UnavailableCommandList RENAME TO CommandList", Poco::Data::Keywords::now;
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "failed upgrade lookups must prevent sending or scheduling");
		const auto next = Upgrade(serial);
		Check(next.status == OK && connection->FrameCount() == 1, "a lookup failure must release the reservation");
	}

	std::shared_ptr<TestConnection> ExpectUnresolvedScheduledUpgrade(
			Gateway &gateway, const std::string &serial, const std::string &uuid, std::uint64_t reportedConfiguration) {
		auto connection = gateway.Connect(serial, Send::Confirm, Ack, reportedConfiguration);
		Check(!CommandManager()->IsCommandRunning(uuid), "the old session must have no outstanding RPC");
		ExpectLegacyUpgradesBlocked(serial, uuid);
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		const auto history = CommandHistory(serial);
		Check(busy.find(uuid) != std::string::npos && connection->FrameCount() == 0 &&
				  history.size() == 1 && history.front().UUID == uuid && history.front().Status == "executed" &&
				  history.front().Executed > 0 && history.front().Completed == 0,
			  "the stored scheduled upgrade must block dispatch without a new frame or history record");
		return connection;
	}

	void TestInvalidOptions(Gateway &gateway) {
		const std::string serial = "020000000091";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		for (const auto *options : {R"(,"onlineOnly":"true")", R"(,"onlineOnly":1)",
									R"(,"onlineOnly":null)", R"(,"onlineOnly":true,"when":1)"}) {
			ExpectGatewayError(Upgrade(serial, options), 1018);
		}
		for (const std::string options : {R"(,"uri":"")", R"(,"uri":"  ")", R"(,"uri":123)",
										   R"(,"uri":null)", R"(,"uri":"https://")", R"(,"uri":"bad uri")"}) {
			ExpectGatewayError(Post(serial, "upgrade", options), 1018);
			ExpectGatewayError(Post(serial, "upgrade", options + OnlineOnly), 1018);
			ExpectGatewayError(Post(serial, "upgrade", options + When(Utils::Now() + 3600)), 1018);
		}
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "invalid upgrade requests must send no frame and leave no record");
	}

	void TestKafkaRejection(Gateway &gateway) {
		const std::string serial = "020000000092";
		CreateDevice(serial);
		ScopedAPServer useKafka(AP_KAFKA_Server());
		auto connection = gateway.Connect(serial);
		ExpectGatewayError(Upgrade(serial, OnlineOnly), 1029);
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "Kafka rejection must send no frame and leave no record");
	}

	void TestSignatureRequirement(Gateway &gateway) {
		const std::string serial = "020000000093";
		CreateDevice(serial, true);
		auto connection = gateway.Connect(serial);
		ExpectGatewayError(Upgrade(serial, OnlineOnly), 1146);
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "missing required signature must prevent dispatch and leave no record");

		const auto response = Upgrade(serial, OnlineOnly, "?FWsignature=test-signature");
		const auto frame = connection->WaitForFrame();
		ExpectUpgradeResult(response, frame, "completed");
		Check(frame.payload->getObject("params")->getValue<std::string>("signature") == "test-signature",
			  "signed upgrade must deliver the provided signature to the device");
	}

	void TestDisconnectDuringSend(Gateway &gateway) {
		const std::string serial = "020000000094";
		CreateDevice(serial);
		auto disconnected = gateway.Connect(serial, Send::Disconnect);
		ExpectGatewayError(Upgrade(serial, OnlineOnly), 1033);
		Check(disconnected->FrameCount() == 1 && CommandHistory(serial).empty(),
			  "failed send must leave no record");

		auto reconnected = gateway.Connect(serial);
		const auto response = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(response, reconnected->WaitForFrame(), "completed");
		Check(CommandHistory(serial).size() == 1, "only the successful retry must be recorded");
	}

	void TestAcknowledgementBeforeSendFailure(Gateway &gateway) {
		const std::string serial = "020000000107";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::ReplyBeforeSendFailure);
		const auto response = Upgrade(serial, OnlineOnly);
		const auto frame = connection->WaitForFrame();
		ExpectUpgradeResult(response, frame, "completed");
		Check(connection->FrameCount() == 1 && CommandHistory(serial).size() == 1,
			  "the acknowledgement must confirm the original send and record its result");
	}

	void TestBusyWithAnotherCommand(Gateway &gateway) {
		const std::string serial = "020000000095";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::Confirm, "");
		HttpResponse reboot;
		Worker request([&] { reboot = Post(serial, "reboot", ""); });
		const auto frame = connection->WaitForFrame();
		const auto response = Upgrade(serial, OnlineOnly);
		connection->Respond(frame);
		request.Finish();

		ExpectGatewayError(response, 1145);
		Check(frame.payload->getValue<std::string>("method") == "reboot" &&
				  reboot.status == OK && connection->FrameCount() == 1 &&
				  CommandHistory(serial).size() == 1,
			  "upgrade must leave the active reboot as the only frame and history entry");
	}

	const std::string ConfigureOptions = R"(,"UUID":1,"configuration":"{\"uuid\":1}")";

	const std::string ScheduledOptions =
		R"(,"UUID":1,"configuration":"{\"uuid\":1,\"unit\":{\"name\":\"scheduled-config\"}}")";

	HttpResponse DeleteCommand(const std::string &uuid) {
		Test::MockHTTPServerResponse response;
		Test::MockHTTPServerRequest request(response, "");
		request.setMethod(Poco::Net::HTTPRequest::HTTP_DELETE);
		request.setURI("/api/v1/command/" + uuid);
		request.set("X-API-KEY", Daemon()->Hash());
		request.set("X-INTERNAL-NAME", "mango-fms");
		RESTAPIHandler::BindingMap bindings;
		Check(RESTAPIHandler::ParseBindings(request.getURI(), RESTAPI_command::PathName(), bindings),
			  "command deletion must match the REST route");
		RESTAPI_GenericServerAccounting accounting;
		RESTAPI_command handler(bindings, Poco::Logger::root(), accounting, 1, true);
		Worker worker([&] { handler.handleRequest(request, response); });
		worker.Finish();
		const auto body = response.Body();
		return {response.getStatus(), body.empty() ? Poco::JSON::Object::Ptr{} : Parse(body)};
	}

	void DeleteConfigure(const std::string &uuid) {
		Check(DeleteCommand(uuid).status == OK, "scheduled configure cancellation must succeed");
	}

	Poco::Net::HTTPResponse::HTTPStatus BulkDeleteCommands(const std::string &serial, const std::string &dates = "") {
		Test::MockHTTPServerResponse response;
		Test::MockHTTPServerRequest request(response, "");
		request.setMethod(Poco::Net::HTTPRequest::HTTP_DELETE);
		request.setURI("/api/v1/commands?serialNumber=" + serial + dates);
		request.set("X-API-KEY", Daemon()->Hash());
		request.set("X-INTERNAL-NAME", "mango-fms");
		RESTAPIHandler::BindingMap bindings;
		Check(RESTAPIHandler::ParseBindings(Poco::URI(request.getURI()).getPath(), RESTAPI_commands::PathName(), bindings),
			  "bulk command deletion must match the REST route");
		RESTAPI_GenericServerAccounting accounting;
		RESTAPI_commands handler(bindings, Poco::Logger::root(), accounting, 1, true);
		Worker worker([&] { handler.handleRequest(request, response); });
		worker.Finish();
		return response.getStatus();
	}

	std::string SubmittedOn(std::uint64_t submitted) {
		const auto date = std::to_string(submitted);
		return "&startDate=" + date + "&endDate=" + date;
	}

	std::string AddTerminalCommand(const std::string &serial, std::uint64_t submitted,
								   const std::string &type = "reboot") {
		GWObjects::CommandDetails entry;
		entry.UUID = MicroServiceCreateUUID();
		entry.SerialNumber = serial;
		entry.Command = type;
		entry.Submitted = entry.Executed = submitted;
		Check(StorageService()->AddCommand(entry.SerialNumber, entry,
										   Storage::CommandExecutionType::COMMAND_COMPLETED, true),
			  "could not seed completed command history");
		return entry.UUID;
	}

	void ExpectUpgradeDeletionBusy(const std::string &uuid) {
		const auto description = ExpectGatewayError(DeleteCommand(uuid), 1145);
		Check(description.find(uuid) != std::string::npos, "deletion error must identify the protected upgrade");
	}

	void TestScheduledUpgradeSurvivesReconnectAndRestart(Gateway &gateway, const std::string &executable,
														  const std::string &config, const std::string &dbPath) {
		const std::string serial = "020000000111";
		CreateDevice(serial);
		auto uuid = ExpectPending(Upgrade(serial), 0);
		auto first = gateway.Connect(serial, Send::Confirm, "");
		RunScheduler();
		const auto record = CommandRecord(uuid);
		Check(first->FrameCount() == 1 && CommandManager()->IsCommandRunning(uuid) &&
				  record.Status == "executed" && record.Executed > 0 && record.Completed == 0,
			  "the scheduler must transmit the legacy upgrade and leave its acknowledgement outstanding");

		ExpectUpgradeDeletionBusy(uuid);
		Check(CommandManager()->IsCommandRunning(uuid), "rejecting deletion must preserve outstanding RPC tracking");
		const auto terminal = AddTerminalCommand(serial, record.Submitted, "upgrade");
		GWObjects::CommandDetails removed;
		Check(BulkDeleteCommands(serial) == OK && !StorageService()->GetCommand(terminal, removed) &&
				  CommandRecord(uuid).Executed == record.Executed,
			  "bulk deletion must clean terminal history while retaining the executed upgrade");

		const auto archived = AddTerminalCommand(serial, record.Submitted, "upgrade");
		Check(StorageService()->RemoveCommandListRecordsOlderThan(record.Submitted + 1) &&
				  !StorageService()->GetCommand(archived, removed) && CommandRecord(uuid).Executed == record.Executed,
			  "history retention must delete finished rows and preserve the unresolved upgrade");

		first->Disconnect();
		const auto configuration = DeviceRecord(serial).UUID;
		auto reconnected = ExpectUnresolvedScheduledUpgrade(gateway, serial, uuid, configuration);
		auto child = Poco::Process::launch(executable,
			{"--check-scheduled-upgrade-after-restart", config, serial, uuid, std::to_string(configuration)});
		Check(child.wait() == 0, "a fresh gateway must reject the second dispatch after attempted deletion");

		const std::string otherSerial = "020000000119";
		CreateDevice(otherSerial);
		auto other = gateway.Connect(otherSerial);
		const auto otherUpgrade = Upgrade(otherSerial, OnlineOnly);
		ExpectUpgradeResult(otherUpgrade, other->WaitForFrame(), "completed");
		const auto future = Utils::Now() + 3600;
		ExpectPending(Upgrade(otherSerial, When(future)), future);

		Poco::Data::Session session("SQLite", dbPath);
		auto older = Utils::Now() - CommandManager()->CommandTimeout() - 1;
		session << "UPDATE CommandList SET Submitted=? WHERE UUID=?", Poco::Data::Keywords::use(older),
			Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
		RunScheduler();
		Check(CommandRecord(uuid).Status == "timedout" && first->FrameCount() == 1 && reconnected->FrameCount() == 0,
			  "scheduler cleanup must expire the unresolved upgrade");
		const auto upgrade = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(upgrade, reconnected->WaitForFrame(), "completed");
		Check(reconnected->FrameCount() == 1 && CommandHistory(serial).size() == 2,
			  "expiry must admit one new dispatch and retain the original record");
		Check(DeleteCommand(uuid).status == OK && !StorageService()->GetCommand(uuid, removed),
			  "single delete must accept legacy timed-out history even with a zero Completed timestamp");
	}

	void TestInvalidScheduledUpgrades(Gateway &gateway, const std::string &dbPath) {
		const std::string serial = "020000000160";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		Poco::Data::Session session("SQLite", dbPath);
		const auto due = Utils::Now() + 3600;
		for (std::string details : {
				 R"({"uri":"https://example.test/secret?token=private")", "[]", "null", "{}",
				 R"({"serial":"020000000160"})", R"({"serial":"020000000160","uri":42})",
				 R"({"serial":"020000000160","uri":""})", R"({"serial":"020000000160","uri":"bad uri"})",
				 R"({"uri":"https://example.test/secret"})", R"({"serial":1,"uri":"https://example.test/secret"})",
				 R"({"serial":"020000000161","uri":"https://example.test/secret"})"}) {
			auto uuid = ExpectPending(Upgrade(serial, When(due)), due);
			session << "UPDATE CommandList SET Details=?, RunAt=0 WHERE UUID=?",
				Poco::Data::Keywords::use(details), Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
			RunScheduler();
			const auto failed = CommandRecord(uuid);
			Check(failed.Status == "failed" && failed.Executed == 0 && failed.Completed >= failed.Submitted &&
					  failed.ErrorCode == 1018 && failed.ErrorText.find("upgrade") != std::string::npos &&
					  failed.ErrorText.find("secret") == std::string::npos && !CommandManager()->IsCommandRunning(uuid) &&
					  connection->FrameCount() == 0, "invalid stored upgrade must fail before dispatch: " + details);

			auto older = Utils::Now() - CommandManager()->CommandTimeout() - 1;
			session << "UPDATE CommandList SET Submitted=? WHERE UUID=?", Poco::Data::Keywords::use(older),
				Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
			RunScheduler();
			const auto retained = CommandRecord(uuid);
			Check(retained.Status == "failed" && retained.Executed == 0 && retained.Completed == failed.Completed &&
					  connection->FrameCount() == 0, "expiry must preserve a terminal validation failure");
		}
		const auto valid = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(valid, connection->WaitForFrame(), "completed");
		Check(connection->FrameCount() == 1, "invalid command history must allow the next valid online-only upgrade");
	}

	void TestInvalidUpgradeRace(Gateway &gateway, const std::string &dbPath) {
		enum class Change { Cancel, Correct, Claim };
		Poco::Data::Session session("SQLite", dbPath);
		for (const auto change : {Change::Cancel, Change::Correct, Change::Claim}) {
			const auto serial = "02000000016" + std::to_string(1 + static_cast<int>(change));
			CreateDevice(serial);
			auto uuid = ExpectPending(Upgrade(serial), 0);
			auto original = CommandRecord(uuid);
			session << "UPDATE CommandList SET Details='{' WHERE UUID=?",
				Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
			auto connection = gateway.Connect(serial);
			{
				PauseAtLog pause(Poco::Logger::get("CMD-MGR-SCHEDULER"),
								 "Serial=" + serial + " Command=upgrade Preparing execution.");
				Worker scheduler(RunScheduler);
				pause.Wait();
				if (change == Change::Cancel) {
					Check(DeleteCommand(uuid).status == OK, "cancellation must win before validation");
				} else if (change == Change::Correct) {
					session << "UPDATE CommandList SET Details=? WHERE UUID=?", Poco::Data::Keywords::use(original.Details),
						Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
				} else {
					session << "UPDATE CommandList SET Executed=Submitted WHERE UUID=?",
						Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
				}
				pause.Resume();
				scheduler.Finish();
			}
			Check(connection->FrameCount() == 0, "a stale invalid payload must never dispatch");
			if (change == Change::Cancel) {
				Check(CommandHistory(serial).empty(), "validation must not recreate a canceled command");
			} else if (change == Change::Correct) {
				Check(CommandRecord(uuid).Status == "pending" && CommandRecord(uuid).Details == original.Details,
					  "validation must preserve a corrected payload");
				RunScheduler();
				Check(connection->FrameCount() == 1, "the scheduler must dispatch the corrected payload exactly once");
				WaitForCommandStatus(uuid, "completed");
			} else {
				const auto claimed = CommandRecord(uuid);
				Check(claimed.Status == "pending" && claimed.Executed > 0 && claimed.Completed == 0,
					  "validation must not overwrite a concurrent dispatch claim");
			}
		}
	}

	void TestUpgradeTransportException(Gateway &gateway) {
		const std::string serial = "020000000164";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Upgrade(serial), 0);
		auto connection = gateway.Connect(serial, Send::ThrowAfterWrite);
		RunScheduler();
		const auto retry = CommandRecord(uuid);
		Check(connection->FrameCount() == 1 && retry.Status == "retrying" && retry.lastTry > 0 &&
				  retry.Completed == 0 && retry.ErrorCode == 0,
			  "a transport exception after writing must keep the existing retry protection");
		ExpectUpgradeDeletionBusy(uuid);
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		Check(busy.find(uuid) != std::string::npos && connection->FrameCount() == 1,
			  "a transport exception must keep the original upgrade blocking admission");
	}

	void TestUpgradeCancellationBeforeClaim(Gateway &gateway) {
		for (const bool bulk : {false, true}) {
			const std::string serial = bulk ? "020000000151" : "020000000150";
			CreateDevice(serial);
			const auto uuid = ExpectPending(Upgrade(serial), 0);
			auto connection = gateway.Connect(serial);
			PauseAtLog pause(Poco::Logger::get("CMD-MGR-SCHEDULER"),
							"Serial=" + serial + " Command=upgrade Preparing execution.");
			Worker scheduler(RunScheduler);
			pause.Wait();
			const auto deleted = bulk ? BulkDeleteCommands(serial) : DeleteCommand(uuid).status;
			pause.Resume();
			scheduler.Finish();
			Check(deleted == OK && connection->FrameCount() == 0 && CommandHistory(serial).empty(),
				  "canceling an unsent upgrade must prevent dispatch even after the scheduler reads it");
		}
	}

	void TestUpgradeReplacementBeforeReservation(Gateway &gateway) {
		const std::string serial = "020000000158";
		CreateDevice(serial);
		const auto original = ExpectPending(Upgrade(serial), 0);
		auto connection = gateway.Connect(serial);
		PauseAtLog pause(Poco::Logger::get("CMD-MGR-SCHEDULER"),
						 "Serial=" + serial + " Command=upgrade Starting processing.");
		Worker scheduler(RunScheduler);
		pause.Wait();
		const auto replacement = Post(serial, "upgrade", R"(,"uri":"https://example.test/new.bin")");
		pause.Resume();
		scheduler.Finish();
		const auto history = CommandHistory(serial);
		Check(replacement.status == OK && history.size() == 1 && history.front().UUID != original &&
				  history.front().UUID == replacement.body->getValue<std::string>("UUID") &&
				  connection->FrameCount() == 1 &&
				  connection->WaitForFrame().payload->getObject("params")->getValue<std::string>("uri") ==
					  "https://example.test/new.bin",
			  "a scheduler batch must skip an unsent upgrade replaced before reservation");
	}

	void TestUpgradeDeletionDuringDispatch(Gateway &gateway) {
		const std::string serial = "020000000152";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Upgrade(serial), 0);
		const auto terminal = AddTerminalCommand(serial, Utils::Now(), "upgrade");
		auto connection = gateway.Connect(serial, Send::Hold, "");
		Worker scheduler(RunScheduler);
		const auto frame = connection->WaitForFrame();
		const auto claimed = CommandRecord(uuid);
		ExpectLegacyUpgradesBlocked(serial, uuid);
		ExpectUpgradeDeletionBusy(uuid);
		const auto bulk = BulkDeleteCommands(serial);
		const auto tracked = CommandManager()->IsCommandRunning(uuid);
		connection->Release();
		scheduler.Finish();

		GWObjects::CommandDetails removed;
		Check(claimed.Status == "pending" && claimed.Completed == 0 && claimed.Executed > 0 &&
				  bulk == OK && tracked && CommandRecord(uuid).Executed == claimed.Executed &&
				  !StorageService()->GetCommand(terminal, removed) && connection->FrameCount() == 1,
			  "both deletes must keep a claimed pending upgrade and its RPC, and bulk must remove terminal history");
		connection->Respond(frame);
		WaitForCommandStatus(uuid, "completed");
		Check(DeleteCommand(uuid).status == OK && !StorageService()->GetCommand(uuid, removed),
			  "single delete must allow the upgrade once its acknowledgement is recorded");
	}

	void TestUpgradeRetryPreservesProtection(Gateway &gateway, const std::string &dbPath,
											 const std::string &executable, const std::string &config) {
		const std::string serial = "020000000153";
		CreateDevice(serial);
		auto uuid = ExpectPending(Upgrade(serial), 0);
		auto first = gateway.Connect(serial, Send::Disconnect);
		RunScheduler();
		const auto retry = CommandRecord(uuid);
		Check(first->FrameCount() == 1 && retry.Status == "retrying" && retry.Executed == 0 && retry.lastTry > 0,
			  "a failed send must keep its usual retry time and record the attempted dispatch");
		auto reconnected = gateway.Connect(serial);
		ExpectUpgradeDeletionBusy(uuid);
		Check(BulkDeleteCommands(serial) == OK && CommandRecord(uuid).Status == "retrying",
			  "history deletion must preserve an upgrade queued to retry an uncertain send");
		ExpectLegacyUpgradesBlocked(serial, uuid);
		auto child = Poco::Process::launch(executable, {"--check-retry-after-restart", config, serial, uuid});
		Check(child.wait() == 0, "a restarted gateway must block submissions until the earlier attempt resolves");
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		RunScheduler();
		Check(busy.find(uuid) != std::string::npos && reconnected->FrameCount() == 0,
			  "the stored attempt must block online-only dispatch and wait for the usual retry interval");

		Poco::Data::Session session("SQLite", dbPath);
		auto due = Utils::Now() - CommandManager()->CommandRetry() - 1;
		session << "UPDATE CommandList SET LastTry=? WHERE UUID=?", Poco::Data::Keywords::use(due),
			Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
		RunScheduler();
		WaitForCommandStatus(uuid, "completed");
		Check(reconnected->FrameCount() == 1 && CommandRecord(uuid).Completed > 0 &&
				  reconnected->WaitForFrame().payload->getObject("params")->getValue<std::string>("uri") ==
					  "https://example.test/firmware.bin",
			  "only the original upgrade may retry when due");
		const auto next = Post(serial, "upgrade", R"(,"uri":"https://example.test/new.bin")");
		Check(next.status == OK && reconnected->FrameCount() == 2 &&
				  reconnected->WaitForFrame(1).payload->getObject("params")->getValue<std::string>("uri") ==
					  "https://example.test/new.bin", "the new firmware may be sent once the retry completes");
	}

	void TestDirectUpgradeSendFailurePreservesProtection(Gateway &gateway) {
		const std::string serial = "020000000154";
		CreateDevice(serial);
		auto first = gateway.Connect(serial, Send::Disconnect);
		const auto response = Upgrade(serial);
		Check(response.status == OK && response.body->getValue<std::string>("status") == "retrying" &&
				  first->FrameCount() == 1, "an unconfirmed direct legacy send must enter the retry queue");
		const auto uuid = response.body->getValue<std::string>("UUID");
		auto reconnected = gateway.Connect(serial);
		ExpectUpgradeDeletionBusy(uuid);
		Check(BulkDeleteCommands(serial) == OK && CommandRecord(uuid).Status == "retrying",
			  "both deletion routes must keep an unconfirmed direct send");
		ExpectLegacyUpgradesBlocked(serial, uuid);
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		Check(busy.find(uuid) != std::string::npos && reconnected->FrameCount() == 0,
			  "an unconfirmed direct send must still block a second online-only upgrade");
		RunScheduler();
		WaitForCommandStatus(uuid, "completed");
		Check(reconnected->FrameCount() == 1, "the direct legacy upgrade must retain its normal retry behavior");
	}

	void TestDeviceDeletionPreservesUpgrade(Gateway &gateway) {
		std::string serial = "020000000155";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Upgrade(serial), 0);
		auto first = gateway.Connect(serial, Send::Confirm, "");
		RunScheduler();
		Check(first->FrameCount() == 1 && CommandRecord(uuid).Status == "executed",
			  "the scheduler must send the upgrade before device deletion");
		first->Disconnect();

		AddTerminalCommand(serial, Utils::Now(), "upgrade");
		GWObjects::Device removed;
		Check(StorageService()->DeleteDevice(serial) && !StorageService()->GetDevice(serial, removed),
			  "device deletion must still remove the device record");
		CreateDevice(serial);
		ExpectUnresolvedScheduledUpgrade(gateway, serial, uuid, DeviceRecord(serial).UUID);
	}

	void ExpectCommittedConfiguration(const Frame &frame, const GWObjects::Device &committed) {
		const auto config = frame.payload->getObject("params")->getObject("config");
		Check(frame.payload->getValue<std::string>("method") == "configure" &&
				  config->getValue<std::uint64_t>("uuid") == committed.UUID && !config->has("unit"),
			  "automatic configure must send the committed configuration instead of the scheduled payload");
	}

	void TestCancelledConfigureReconciliation(Gateway &gateway) {
		for (const bool matches : {false, true}) {
			const std::string serial = matches ? "020000000134" : "020000000135";
			CreateDevice(serial);
			const auto committed = DeviceRecord(serial);
			const auto due = Utils::Now() + 3600;
			const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions + When(due)), due);
			Check(DeviceRecord(serial).pendingConfigurationCmd == uuid, "the queued command must own its pending state");
			DeleteConfigure(uuid);
			const auto cleared = DeviceRecord(serial);
			Check(cleared.UUID == committed.UUID && cleared.Configuration == committed.Configuration &&
					  cleared.pendingConfigurationCmd.empty() && cleared.pendingConfiguration.empty() &&
					  cleared.pendingUUID == 0 && CommandHistory(serial).empty(),
				  "cancellation must atomically clear only the scheduled command and its pending state");

			const auto reported = matches ? committed.UUID : committed.UUID - 1;
			auto connection = gateway.Connect(serial, Send::Confirm, "", reported);
			connection->ReportState(reported);
			Check(connection->FrameCount() == (matches ? 0u : 1u),
				  "reconnection must reconcile a mismatch once and send nothing for a match");
			if (!matches) {
				ExpectCommittedConfiguration(connection->WaitForFrame(), committed);
			}
		}
	}

	void TestBulkCancelledConfigureReconciliation(Gateway &gateway) {
		struct Scenario {
			const char *serial;
			bool dateFilter;
			bool alreadyCurrent;
		};
		for (const auto &scenario : {Scenario{"020000000142", false, false},
									 Scenario{"020000000143", true, false},
									 Scenario{"020000000144", true, true}}) {
			const std::string serial = scenario.serial;
			CreateDevice(serial);
			const auto committed = DeviceRecord(serial);
			const auto due = Utils::Now() + 3600;
			const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions + When(due)), due);
			const auto submitted = CommandRecord(uuid).Submitted;
			const auto earlier = AddTerminalCommand(serial, submitted - 1);
			const auto later = AddTerminalCommand(serial, submitted + 1);
			const auto eligible = AddTerminalCommand(serial, submitted, "configure");

			Check(BulkDeleteCommands(serial, scenario.dateFilter ? SubmittedOn(submitted) : "") == OK,
				  "bulk deletion must accept the selected command range");
			const auto cleared = DeviceRecord(serial);
			GWObjects::CommandDetails unused;
			Check(!StorageService()->GetCommand(uuid, unused) && !StorageService()->GetCommand(eligible, unused) &&
					  StorageService()->GetCommand(earlier, unused) == scenario.dateFilter &&
					  StorageService()->GetCommand(later, unused) == scenario.dateFilter &&
					  cleared.pendingConfigurationCmd.empty() && cleared.pendingConfiguration.empty() &&
					  cleared.pendingUUID == 0 && cleared.UUID == committed.UUID && cleared.Configuration == committed.Configuration,
				  "bulk cancellation must preserve the committed configuration and honor both date boundaries");

			const auto reported = scenario.alreadyCurrent ? committed.UUID : committed.UUID - 1;
			auto connection = gateway.Connect(serial, Send::Confirm, "", reported);
			connection->ReportState(reported);
			Check(connection->FrameCount() == (scenario.alreadyCurrent ? 0u : 1u) &&
					  !StorageService()->GetCommand(uuid, unused),
				  "bulk cancellation must avoid recovery history and dispatch once only for a mismatch");
			if (!scenario.alreadyCurrent) {
				ExpectCommittedConfiguration(connection->WaitForFrame(), committed);
			}
		}
	}

	void TestBulkDeletePreservesNewerConfigure(Gateway &gateway) {
		const std::string serial = "020000000145";
		const std::string unrelated = "020000000146";
		CreateDevice(serial);
		CreateDevice(unrelated);
		const auto due = Utils::Now() + 3600;
		auto older = CommandRecord(ExpectPending(Post(serial, "configure", ConfigureOptions + When(due)), due));
		const auto replacement = ExpectPending(Post(serial, "configure", ScheduledOptions + When(due)), due);
		const auto other = ExpectPending(Post(unrelated, "configure", ScheduledOptions + When(due)), due);
		const auto pending = DeviceRecord(serial);
		older.Submitted = std::min(CommandRecord(other).Submitted, CommandRecord(replacement).Submitted) - 1;
		Check(StorageService()->AddCommand(older.SerialNumber, older, Storage::CommandExecutionType::COMMAND_PENDING, true),
			  "could not seed an older configure alongside the newer owner");

		Check(BulkDeleteCommands(serial, SubmittedOn(older.Submitted)) == OK,
			  "bulk deletion of the older command must succeed");
		const auto actual = DeviceRecord(serial);
		GWObjects::CommandDetails removed;
		Check(!StorageService()->GetCommand(older.UUID, removed) && CommandRecord(replacement).RunAt == due &&
				  CommandRecord(other).RunAt == due && DeviceRecord(unrelated).pendingConfigurationCmd == other &&
				  actual.pendingConfigurationCmd == replacement && actual.pendingUUID == pending.pendingUUID &&
				  actual.pendingConfiguration == pending.pendingConfiguration,
			  "bulk deletion must preserve a newer owner and other devices");

		// A legacy pending payload with no recorded owner must keep its command history.
		auto legacy = DeviceRecord(unrelated);
		legacy.pendingConfigurationCmd.clear();
		Check(StorageService()->UpdateDevice(legacy), "could not seed a legacy configuration without an owner");
		const auto finished = AddTerminalCommand(unrelated, Utils::Now());
		Check(BulkDeleteCommands(unrelated) == OK && CommandRecord(other).Status == "pending" &&
				  !StorageService()->GetCommand(finished, removed) &&
				  DeviceRecord(unrelated).pendingConfiguration == legacy.pendingConfiguration,
			  "bulk deletion must skip ambiguous configure history while cleaning unrelated terminal commands");
	}

	void TestBulkDeleteAfterConfigureClaim(Gateway &gateway) {
		const std::string serial = "020000000147";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions), 0);
		const auto history = AddTerminalCommand(serial, Utils::Now(), "configure");
		auto connection = gateway.Connect(serial, Send::Hold, "");
		Worker scheduler(RunScheduler);
		const auto frame = connection->WaitForFrame();
		const auto claimed = CommandRecord(uuid);
		const auto status = BulkDeleteCommands(serial);

		connection->Release();
		scheduler.Finish();
		GWObjects::CommandDetails removed;
		Check(claimed.Status == "executing" && claimed.Executed > 0 && status == OK &&
				  CommandRecord(uuid).Executed == claimed.Executed &&
				  DeviceRecord(serial).pendingConfigurationCmd == uuid &&
				  !StorageService()->GetCommand(history, removed),
			  "bulk deletion must retain transmission evidence once the scheduler has claimed the configure");
		connection->ReportState(DeviceRecord(serial).UUID - 1);
		Check(connection->FrameCount() == 1, "a configure with an unresolved acknowledgement must not be sent twice");
		connection->Respond(frame, ConfigureReply(frame));
		WaitForCommandStatus(uuid, "completed");
	}

	void TestBulkDeleteRollbackAfterRestart(const std::string &executable, const std::string &config,
											const std::string &dbPath) {
		std::string serial = "020000000148";
		CreateDevice(serial);
		const auto due = Utils::Now() + 3600;
		const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions + When(due)), due);
		const auto expected = DeviceRecord(serial);
		Poco::Data::Session session("SQLite", dbPath);
		// The injected configure deletion failure must roll back terminal history cleanup and owner cleanup.
		session << "WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n<256) "
				   "INSERT INTO CommandList (UUID, SerialNumber, Command, Status, Submitted, Executed, Completed) "
				   "SELECT printf('bulk-history-%03d',n), ?, 'reboot', 'completed', 1, 1, 1 FROM rows",
			Poco::Data::Keywords::use(serial), Poco::Data::Keywords::now;
		session << "CREATE TRIGGER fail_bulk_delete BEFORE DELETE ON CommandList "
				   "WHEN OLD.Command='configure' BEGIN SELECT RAISE(ABORT, 'simulated bulk delete failure'); END;",
			Poco::Data::Keywords::now;
		Check(BulkDeleteCommands(serial) == Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR,
			  "a failed delete batch must fail the bulk request");
		std::uint64_t remaining = 0;
		session << "SELECT COUNT(*) FROM CommandList WHERE SerialNumber=?", Poco::Data::Keywords::into(remaining),
			Poco::Data::Keywords::use(serial), Poco::Data::Keywords::now;
		const auto rolledBack = DeviceRecord(serial);
		Check(remaining == 257 && CommandRecord(uuid).Status == "pending" &&
				  rolledBack.pendingConfigurationCmd == uuid && rolledBack.pendingUUID == expected.pendingUUID &&
				  rolledBack.pendingConfiguration == expected.pendingConfiguration,
			  "a failed delete must roll back pending-state cleanup and any earlier delete batch");
		session << "DROP TRIGGER fail_bulk_delete", Poco::Data::Keywords::now;

		auto child = Poco::Process::launch(executable, {"--check-bulk-delete-rollback", config, serial, uuid});
		Check(child.wait() == 0 && DeviceRecord(serial).pendingConfigurationCmd.empty() && CommandHistory(serial).empty(),
			  "a fresh process must see a consistent queue and be able to cancel it");
	}

	void TestCancelAfterSchedulerSelection(Gateway &gateway, bool bulk = false) {
		const std::string serial = bulk ? "020000000149" : "020000000136";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions), 0);
		auto connection = gateway.Connect(serial);
		PauseAtLog pause(Poco::Logger::get("CMD-MGR-SCHEDULER"),
						 "Serial=" + serial + " Command=configure Starting processing.");
		Worker scheduler(RunScheduler);
		pause.Wait();
		if (bulk) {
			Check(BulkDeleteCommands(serial) == OK, "bulk cancellation before the scheduler claim must succeed");
		} else {
			DeleteConfigure(uuid);
		}
		pause.Resume();
		scheduler.Finish();
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "the scheduler must skip a canceled configure already present in its ready batch");
	}

	void TestConfigureQueueFailureAndNewerOwner(Gateway &gateway, const std::string &dbPath) {
		const std::string serial = "020000000137";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		const auto due = Utils::Now() + 3600;
		const auto original = ExpectPending(Post(serial, "configure", ConfigureOptions + When(due)), due);
		auto oldRecord = CommandRecord(original);
		const auto previous = DeviceRecord(serial);
		Poco::Data::Session session("SQLite", dbPath);
		session << "CREATE TRIGGER reject_configure_queue BEFORE INSERT ON CommandList "
				   "WHEN NEW.Command='configure' BEGIN SELECT RAISE(ABORT, 'simulated queue write failure'); END;",
			Poco::Data::Keywords::now;

		const auto failed = Post(serial, "configure", ScheduledOptions + When(due));
		const auto recovered = DeviceRecord(serial);
		Check(failed.status == Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR &&
				  recovered.pendingConfigurationCmd == original && recovered.pendingUUID == previous.pendingUUID &&
				  recovered.pendingConfiguration == previous.pendingConfiguration && connection->FrameCount() == 0 &&
				  CommandHistory(serial).size() == 1 && CommandRecord(original).Details == oldRecord.Details,
			  "failed queue insertion must roll back the old removal and all changes to pending configuration");
		session << "DROP TRIGGER reject_configure_queue", Poco::Data::Keywords::now;

		const auto replacement = ExpectPending(Post(serial, "configure", ScheduledOptions + When(due)), due);
		const auto newer = DeviceRecord(serial);
		// Retain an older row to exercise cleanup after a different command becomes the owner.
		Check(StorageService()->AddCommand(oldRecord.SerialNumber, oldRecord,
										   Storage::CommandExecutionType::COMMAND_PENDING, true),
			  "could not seed the older command for the cleanup race");
		DeleteConfigure(original);
		const auto afterCleanup = DeviceRecord(serial);
		Check(afterCleanup.pendingConfigurationCmd == replacement && afterCleanup.pendingUUID == newer.pendingUUID &&
				  afterCleanup.pendingConfiguration == newer.pendingConfiguration &&
				  CommandRecord(replacement).RunAt == due && connection->FrameCount() == 0,
			  "cleanup of an old command must preserve the replacement owner and payload");
	}

	void TestExpiredConfigureAfterRestart(const std::string &executable, const std::string &config,
										 const std::string &dbPath) {
		const std::string serial = "020000000138";
		CreateDevice(serial);
		const auto committed = DeviceRecord(serial);
		const auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions), 0);
		Poco::Data::Session session("SQLite", dbPath);
		auto older = Utils::Now() - CommandManager()->CommandTimeout() - 1;
		auto id = uuid;
		session << "UPDATE CommandList SET Submitted=? WHERE UUID=?", Poco::Data::Keywords::use(older),
			Poco::Data::Keywords::use(id), Poco::Data::Keywords::now;
		RunScheduler();
		const auto expired = CommandRecord(uuid);
		const auto cleared = DeviceRecord(serial);
		Check(expired.Status == "expired" && expired.Executed == 0 && cleared.pendingConfiguration.empty() &&
				  cleared.pendingConfigurationCmd.empty() && cleared.pendingUUID == 0 && cleared.UUID == committed.UUID,
			  "offline expiry must keep the unsent evidence and clear its pending configuration");

		auto child = Poco::Process::launch(executable, {"--check-expired-configure", config, serial});
		Check(child.wait() == 0, "a fresh gateway process must reconcile using the committed configuration after expiry");
	}

	void TestUncertainConfigureRecovery(Gateway &gateway, const std::string &dbPath) {
		for (const std::string serial : {"020000000139", "020000000140", "020000000141"}) {
			const bool legacy = serial == "020000000141";
			const bool missingHistory = legacy || serial == "020000000139";
			CreateDevice(serial);
			const auto committed = DeviceRecord(serial);
			auto uuid = ExpectPending(Post(serial, "configure", ScheduledOptions), 0);
			auto original = gateway.Connect(serial, Send::Confirm, "");
			RunScheduler();
			const auto sent = CommandRecord(uuid);
			const auto pending = DeviceRecord(serial);
			Check(sent.Executed > 0 && sent.Status == "executed" && original->FrameCount() == 1,
				  "the scheduler must record the configure attempt and send one frame");
			original->Disconnect();

			Poco::Data::Session session("SQLite", dbPath);
			const auto reported = committed.UUID - 1;
			if (missingHistory) {
				session << "DELETE FROM CommandList WHERE UUID=?", Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
				if (legacy) {
					auto device = serial;
					session << "UPDATE Devices SET pendingConfigurationCmd='' WHERE SerialNumber=?",
						Poco::Data::Keywords::use(device), Poco::Data::Keywords::now;
				}
				session << "ALTER TABLE CommandList RENAME TO UnavailableCommandList", Poco::Data::Keywords::now;
			}
			auto reconnected = gateway.Connect(serial, Send::Confirm, "", reported);
			Check(reconnected->FrameCount() == 0 &&
					  DeviceRecord(serial).pendingConfigurationCmd == (legacy ? "" : uuid) &&
					  DeviceRecord(serial).pendingConfiguration == pending.pendingConfiguration,
				  "lost acknowledgement or lookup error must leave the pending configuration protected");

			if (missingHistory) {
				session << "ALTER TABLE UnavailableCommandList RENAME TO CommandList", Poco::Data::Keywords::now;
				reconnected->ReportState(reported);
				if (legacy) {
					uuid = DeviceRecord(serial).pendingConfigurationCmd;
				}
				const auto recovery = CommandRecord(uuid);
				Check(recovery.Status == "executing" && recovery.Executed > 0 && reconnected->FrameCount() == 0,
					  "missing history must start a bounded recovery window without sending");
				auto older = Utils::Now() - CommandManager()->CommandTimeout() - 1;
				session << "UPDATE CommandList SET Executed=?, Submitted=? WHERE UUID=?",
					Poco::Data::Keywords::use(older), Poco::Data::Keywords::use(older),
					Poco::Data::Keywords::use(uuid), Poco::Data::Keywords::now;
				reconnected->ReportState(reported);
				ExpectCommittedConfiguration(reconnected->WaitForFrame(), committed);
				Check(reconnected->FrameCount() == 1, "recovery may reconcile only the committed configuration");
			} else {
				reconnected->ReportState(pending.pendingUUID);
				const auto applied = DeviceRecord(serial);
				Check(reconnected->FrameCount() == 0 && applied.UUID == pending.pendingUUID &&
						  applied.Configuration == pending.pendingConfiguration && applied.pendingConfigurationCmd.empty(),
					  "an AP report can confirm an uncertain configure without any resend");
			}
		}
	}

	void TestAutomaticConfigureDeferral(Gateway &gateway) {
		struct Scenario {
			const char *serial;
			bool reconnect;
			bool converged;
		};
		for (const auto &scenario : {Scenario{"020000000112", false, false},
									 Scenario{"020000000113", true, false},
									 Scenario{"020000000114", false, true}}) {
			const std::string serial = scenario.serial;
			CreateDevice(serial);
			auto desired = DeviceRecord(serial);
			const auto reported = desired.UUID + 1;
			desired.pendingUUID = desired.UUID + 10;
			Check(StorageService()->UpdateDevice(desired), "could not seed the existing pending configuration");
			auto original = gateway.Connect(serial, Send::Hold, "");
			HttpResponse upgrade;
			Worker request([&] { upgrade = Upgrade(serial, OnlineOnly); });
			const auto upgradeFrame = original->WaitForFrame();

			auto connection = original;
			if (scenario.reconnect) {
				original->Disconnect();
				connection = gateway.Connect(serial, Send::Confirm, Ack, reported);
			} else {
				connection->ReportState(reported);
			}
			const auto frameCount = scenario.reconnect ? 0u : 1u;
			GWObjects::ConnectionState state;
			Check(connection->GetState(state) && state.UUID == reported &&
					  (scenario.reconnect ? state.Firmware == "test-firmware" : state.uptime == 42),
				  "deferral must preserve the AP-reported configuration and normal event processing");
			const auto deferred = DeviceRecord(serial);
			Check(connection->FrameCount() == frameCount && CommandHistory(serial).empty() &&
					  deferred.UUID == desired.UUID && deferred.Configuration == desired.Configuration &&
					  deferred.pendingUUID == desired.pendingUUID && state.PendingUUID == 0,
				  "busy reconciliation must preserve desired and pending configuration without a new command");

			desired.UUID += 2;
			desired.Configuration = R"({"uuid":)" + std::to_string(desired.UUID) + "}";
			Check(StorageService()->UpdateDevice(desired), "could not update the desired configuration during deferral");
			if (scenario.converged) {
				connection->ReportState(desired.UUID);
				Check(DeviceRecord(serial).pendingUUID == 0 && connection->FrameCount() == frameCount,
					  "a matching state report must still clear pending configuration while busy");
			}
			if (!scenario.reconnect) {
				original->Respond(upgradeFrame);
			}
			original->Release();
			request.Finish();
			ExpectUpgradeResult(upgrade, upgradeFrame, scenario.reconnect ? "timedout" : "completed");

			connection->ReportState(scenario.converged ? desired.UUID : reported);
			if (scenario.converged) {
				Check(connection->FrameCount() == frameCount && CommandHistory(serial).size() == 1,
					  "an AP that has converged must receive no automatic configure");
			} else {
				const auto frame = connection->WaitForFrame(frameCount);
				const auto config = frame.payload->getObject("params")->getObject("config");
				Check(connection->FrameCount() == frameCount + 1 &&
						  frame.payload->getValue<std::string>("method") == "configure" &&
						  config->getValue<std::uint64_t>("uuid") == desired.UUID &&
						  DeviceRecord(serial).pendingUUID == desired.UUID && CommandHistory(serial).size() == 2,
					  "the next event must send one configure with the latest desired configuration");
			}
		}
	}

	void TestAutomaticConfigureAdmission(Gateway &gateway) {
		const std::string serial = "020000000115";
		CreateDevice(serial);
		const auto reported = DeviceRecord(serial).UUID - 1;
		auto connection = gateway.Connect(serial, Send::Confirm, "");
		PauseAtLog pause(connection->Logger(), "CFG-UPGRADE(");
		Worker configure([&] { connection->ReportState(reported); });
		pause.Wait();
		const auto beforeRegistration = Upgrade(serial, OnlineOnly);
		const auto framesBeforeRegistration = connection->FrameCount();

		const std::string otherSerial = "020000000116";
		CreateDevice(otherSerial);
		auto otherConnection = gateway.Connect(otherSerial);
		const auto otherUpgrade = Upgrade(otherSerial, OnlineOnly);
		pause.Resume();
		configure.Finish();

		const auto frame = connection->WaitForFrame();
		const auto history = CommandHistory(serial);
		Check(history.size() == 1 && history.front().Command == "configure",
			  "automatic configure must have one history record");
		const auto &configureRecord = history.front();
		const auto whileOutstanding = Upgrade(serial, OnlineOnly);
		const auto details = "UUID=" + configureRecord.UUID + " Command=configure";
		Check(ExpectGatewayError(beforeRegistration, 1145).find(details) != std::string::npos &&
				  ExpectGatewayError(whileOutstanding, 1145).find(details) != std::string::npos &&
				  framesBeforeRegistration == 0 && connection->FrameCount() == 1,
			  "the same configure must block upgrade before registration and while outstanding");
		ExpectUpgradeResult(otherUpgrade, otherConnection->WaitForFrame(), "completed");
		connection->Respond(frame, ConfigureReply(frame));
		WaitForCommandStatus(configureRecord.UUID, "completed");
		const auto upgrade = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(upgrade, connection->WaitForFrame(1), "completed");
	}

	void TestAutomaticConfigureFailureReleasesReservation(Gateway &gateway, const std::string &dbPath) {
		const std::string storageFailure = "020000000117";
		CreateDevice(storageFailure);
		auto stored = gateway.Connect(storageFailure);
		auto expected = DeviceRecord(storageFailure);
		expected.pendingUUID = expected.UUID + 10;
		Check(StorageService()->UpdateDevice(expected), "could not seed the pending configuration UUID");

		GWObjects::CommandDetails scheduled;
		scheduled.SerialNumber = storageFailure;
		scheduled.UUID = "556d551c-1bf0-4b61-a854-7d2ac07f0117";
		scheduled.Command = "configure";
		scheduled.Submitted = Utils::Now();
		scheduled.RunAt = scheduled.Submitted + 3600;
		scheduled.Details = R"({"config":{"uuid":123,"unit":{"name":"scheduled"}}})";
		Check(StorageService()->AddCommand(scheduled.SerialNumber, scheduled, Storage::CommandExecutionType::COMMAND_PENDING),
			  "could not schedule the existing configure");

		const auto checkPreserved = [&] {
			const auto history = CommandHistory(storageFailure);
			const auto actual = DeviceRecord(storageFailure);
			Check(stored->FrameCount() == 0 && history.size() == 1 &&
					  history.front().UUID == scheduled.UUID && history.front().RunAt == scheduled.RunAt &&
					  history.front().Details == scheduled.Details && history.front().Status == "pending" &&
					  history.front().Executed == 0 && history.front().Completed == 0 &&
					  actual.UUID == expected.UUID && actual.Configuration == expected.Configuration &&
					  actual.pendingUUID == expected.pendingUUID &&
					  actual.pendingConfiguration == expected.pendingConfiguration &&
					  actual.pendingConfigurationCmd == expected.pendingConfigurationCmd,
				  "failed automatic configure must preserve the queued configure and device state");
		};

		Poco::Data::Session session("SQLite", dbPath);
		session << "CREATE TRIGGER fail_automatic_configure BEFORE INSERT ON CommandList WHEN NEW.Command='configure' "
				   "BEGIN SELECT RAISE(ABORT, 'simulated automatic configure history failure'); END;",
			Poco::Data::Keywords::now;
		stored->ReportState(expected.UUID - 1);
		checkPreserved();
		session << "DROP TRIGGER fail_automatic_configure", Poco::Data::Keywords::now;
		session << "CREATE TRIGGER fail_configure_state BEFORE UPDATE ON Devices WHEN NEW.pendingUUID <> 0 "
				   "BEGIN SELECT RAISE(ABORT, 'simulated pending configuration write failure'); END;",
			Poco::Data::Keywords::now;
		stored->ReportState(expected.UUID - 1);
		checkPreserved();
		session << "DROP TRIGGER fail_configure_state", Poco::Data::Keywords::now;
		const auto afterStorageFailure = Upgrade(storageFailure, OnlineOnly);
		ExpectUpgradeResult(afterStorageFailure, stored->WaitForFrame(), "completed");

		RunScheduler();
		Check(stored->FrameCount() == 1, "the scheduler must wait until the configure is due");
		auto now = Utils::Now();
		session << "UPDATE CommandList SET RunAt=? WHERE UUID=?", Poco::Data::Keywords::use(now),
			Poco::Data::Keywords::use(scheduled.UUID), Poco::Data::Keywords::now;
		RunScheduler();
		const auto scheduledFrame = stored->WaitForFrame(1);
		Check(scheduledFrame.payload->getValue<std::string>("method") == "configure" &&
				  scheduledFrame.payload->getObject("params")->getObject("config")->getObject("unit")->
					  getValue<std::string>("name") == "scheduled",
			  "the preserved configure must still run with its original payload");

		const std::string sendFailure = "020000000118";
		CreateDevice(sendFailure);
		auto disconnected = gateway.Connect(sendFailure, Send::Disconnect);
		const auto desired = DeviceRecord(sendFailure).UUID;
		disconnected->ReportState(desired - 1);
		Check(disconnected->FrameCount() == 1, "the first configure must reach the simulated send failure");
		auto reconnected = gateway.Connect(sendFailure);
		const auto afterSendFailure = Upgrade(sendFailure, OnlineOnly);
		ExpectUpgradeResult(afterSendFailure, reconnected->WaitForFrame(), "completed");
	}

	void TestAutomaticConfigurePreservesExplicitPendingState(Gateway &gateway) {
		const std::string serial = "020000000129";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		const auto due = Utils::Now() + 3600;
		const auto uuid = ExpectPending(Post(serial, "configure", ConfigureOptions + When(due)), due);
		const auto pending = DeviceRecord(serial);
		Check(!pending.pendingConfiguration.empty() && pending.pendingUUID > 0,
			  "a scheduled REST configure must own the stored pending configuration");

		SetCurrentConfigurationID(serial, 0);
		connection->ReportState(pending.UUID);
		connection->ReportState(pending.UUID - 1);
		const auto actual = DeviceRecord(serial);
		Check(connection->FrameCount() == 0 && CommandHistory(serial).size() == 1 &&
				  actual.UUID == pending.UUID && actual.Configuration == pending.Configuration &&
				  actual.pendingUUID == pending.pendingUUID && actual.pendingConfiguration == pending.pendingConfiguration &&
				  CommandRecord(uuid).RunAt == due,
			  "automatic reconciliation must preserve an explicit scheduled configuration");
	}

	void TestAutomaticConfigureReadsAfterReservation(Gateway &gateway) {
		const std::string serial = "020000000130";
		CreateDevice(serial);
		const auto initial = DeviceRecord(serial);
		auto connection = gateway.Connect(serial);
		PauseAtLog pause(connection->Logger(), "CFG-RECONCILE(");
		Worker automatic([&] { connection->ReportState(initial.UUID - 1); });
		pause.Wait();

		const std::string options =
			R"(,"UUID":1,"configuration":"{\"uuid\":1,\"unit\":{\"name\":\"new-rest-configuration\"}}")";
		const auto configure = Post(serial, "configure", options);
		const auto latest = DeviceRecord(serial);
		pause.Resume();
		automatic.Finish();

		Check(configure.status == OK && latest.pendingUUID == 0 &&
				  latest.Configuration.find("new-rest-configuration") != std::string::npos,
			  "the REST configure must finish persisting new content before automatic admission");
		const auto frame = connection->WaitForFrame(1);
		const auto config = frame.payload->getObject("params")->getObject("config");
		const auto stored = DeviceRecord(serial);
		Check(connection->FrameCount() == 2 && frame.payload->getValue<std::string>("method") == "configure" &&
				  config->getValue<std::uint64_t>("uuid") == latest.UUID &&
				  config->getObject("unit")->getValue<std::string>("name") == "new-rest-configuration" &&
				  stored.UUID == latest.UUID && stored.Configuration == latest.Configuration,
			  "automatic configure must keep and send the latest configuration snapshot");
	}

	void TestAutomaticConfigureFreshMatchOrMissingDevice(Gateway &gateway, const std::string &dbPath) {
		for (const bool missing : {false, true}) {
			const std::string serial = missing ? "020000000131" : "020000000132";
			CreateDevice(serial);
			auto expected = DeviceRecord(serial);
			const auto reported = expected.UUID + 10;
			auto connection = gateway.Connect(serial);
			PauseAtLog pause(connection->Logger(), "CFG-RECONCILE(");
			Worker automatic([&] { connection->ReportState(reported); });
			pause.Wait();

			Poco::Data::Session session("SQLite", dbPath);
			std::string original = serial;
			std::string temporary = "020000000133";
			if (missing) {
				session << "UPDATE Devices SET SerialNumber=? WHERE SerialNumber=?",
					Poco::Data::Keywords::use(temporary), Poco::Data::Keywords::use(original), Poco::Data::Keywords::now;
			} else {
				std::string busyUUID;
				auto busyCommand = APCommands::Commands::unknown;
				auto reservation = CommandManager()->ReserveCommand(
					serial, "fresh-config-writer", APCommands::Commands::configure, busyUUID, busyCommand);
				Check(static_cast<bool>(reservation), "the configuration writer must acquire the reservation first");
				expected.UUID = reported;
				expected.Configuration = R"({"uuid":)" + std::to_string(reported) + "}";
				Check(StorageService()->UpdateDevice(expected), "could not persist the configuration reported by the AP");
			}

			pause.Resume();
			automatic.Finish();
			if (missing) {
				session << "UPDATE Devices SET SerialNumber=? WHERE SerialNumber=?",
					Poco::Data::Keywords::use(original), Poco::Data::Keywords::use(temporary), Poco::Data::Keywords::now;
			}
			const auto actual = DeviceRecord(serial);
			Check(connection->FrameCount() == 0 && CommandHistory(serial).empty() &&
					  actual.UUID == expected.UUID && actual.Configuration == expected.Configuration && actual.pendingUUID == 0,
				  "an absent device or a freshly matching configuration must not trigger automatic dispatch");
			const auto upgrade = Upgrade(serial, OnlineOnly);
			ExpectUpgradeResult(upgrade, connection->WaitForFrame(), "completed");
		}
	}

	void TestRESTConfigureAdmission(Gateway &gateway) {
		const std::string serial = "020000000108";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		auto &logger = Poco::Logger::get("test:rest-configure-admission");
		PauseAtLog pause(logger, "CONFIGURE(");
		HttpResponse configure;
		Worker request([&] { configure = Post(serial, "configure", ConfigureOptions, "", logger); });
		pause.Wait();
		const auto upgrade = Upgrade(serial, OnlineOnly);
		pause.Resume();
		request.Finish();

		Check(ExpectGatewayError(upgrade, 1145).find("Command=configure") != std::string::npos,
			  "upgrade must report the admitted configure command as busy");
		Check(configure.status == OK && connection->FrameCount() == 1 &&
				  connection->WaitForFrame().payload->getValue<std::string>("method") == "configure",
			  "only the admitted REST configure command may reach the device");
		const auto next = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(next, connection->WaitForFrame(1), "completed");
	}

	void TestScheduledConfigureAdmission(Gateway &gateway) {
		const std::string serial = "020000000109";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Post(serial, "configure", ConfigureOptions), 0);
		auto connection = gateway.Connect(serial, Send::Confirm, "");
		PauseAtLog pause(Poco::Logger::get("CMD-MGR-SCHEDULER"),
						 "Serial=" + serial + " Command=configure Preparing execution.");
		Worker scheduler([] {
			Poco::Timer timer;
			CommandManager()->onCommandRunnerTimer(timer);
		});
		pause.Wait();
		const auto duringAdmission = Upgrade(serial, OnlineOnly);
		pause.Resume();
		scheduler.Finish();

		const auto frame = connection->WaitForFrame();
		const auto duringExecution = Upgrade(serial, OnlineOnly);
		connection->Respond(frame, ConfigureReply(frame));
		WaitForCommandStatus(uuid, "completed");

		for (const auto &response : {duringAdmission, duringExecution}) {
			Check(ExpectGatewayError(response, 1145).find("UUID=" + uuid) != std::string::npos,
				  "upgrade must report the scheduled configure command as busy");
		}
		Check(connection->FrameCount() == 1 && frame.payload->getValue<std::string>("method") == "configure",
			  "only the admitted scheduled configure command may reach the device");
		const auto next = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(next, connection->WaitForFrame(1), "completed");
	}

	void TestRejectedAndInvalidReplies(Gateway &gateway) {
		constexpr const char *InvalidAck = "Invalid upgrade acknowledgement";
		struct ReplyCase {
			const char *serial;
			const char *reply;
			std::uint64_t code;
			const char *details;
		};
		for (const auto &test : {
				 ReplyCase{"020000000096", R"({"result":{"status":{"error":73,"text":"rejected"}}})",
						   73, "rejected"},
				 ReplyCase{"020000000097", R"({"error":{"code":71,"message":"RPC rejected"}})",
						   71, "RPC rejected"},
					 ReplyCase{"020000000098", R"({"result":{"status":{}}})", 1, InvalidAck},
					 ReplyCase{"020000000121", R"({"error":{"code":-32602,"message":"Invalid params"}})",
							   1, "Invalid params"},
					 ReplyCase{"020000000122", R"({"error":"rejected","result":{"status":{"error":0}}})",
							   1, InvalidAck},
					 ReplyCase{"020000000123",
							   R"({"error":{"code":71,"message":"RPC rejected"},"result":{"status":{"error":0}}})",
							   1, InvalidAck},
					 ReplyCase{"020000000124", R"({})", 1, InvalidAck},
					 ReplyCase{"020000000125", R"({"error":"rejected"})", 1, InvalidAck},
					 ReplyCase{"020000000126", R"({"error":{"message":"missing code"}})", 1, InvalidAck},
					 ReplyCase{"020000000127", R"({"error":{"code":71}})", 1, InvalidAck}}) {
			CreateDevice(test.serial);
			auto connection = gateway.Connect(test.serial, Send::Confirm, test.reply);
			const auto response = Upgrade(test.serial, OnlineOnly);
			ExpectUpgradeResult(response, connection->WaitForFrame(), "failed", test.code, test.details);
			Check(connection->FrameCount() == 1 && CommandHistory(test.serial).size() == 1,
				  "failed upgrade must record only its terminal result");
		}
	}

	void TestUnsignedUpgradeErrorCode(Gateway &gateway) {
		const std::string serial = "020000000128";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::Confirm,
			R"({"result":{"status":{"error":18446744073709551615,"text":"rejected"}}})");
		const auto response = Upgrade(serial, OnlineOnly);
		Check(response.status == BadRequest && connection->FrameCount() == 1 &&
				  response.body->getValue<std::string>("status") == "failed" &&
				  response.body->getValue<std::uint64_t>("errorCode") ==
					  std::numeric_limits<std::uint64_t>::max(),
			  "upgrade response must preserve the full unsigned error code");
	}

	void TestAcknowledgementPreservesHistory(Gateway &gateway) {
		const std::string serial = "020000000099";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		GWObjects::CommandDetails legacy;
		// A legacy timeout can leave Completed unset, so it still exercises history preservation.
		legacy.UUID = "556d551c-1bf0-4b61-a854-7d2ac07f0089";
		legacy.SerialNumber = serial;
		legacy.Command = "upgrade";
		legacy.Submitted = Utils::Now();
		Check(StorageService()->AddCommand(legacy.SerialNumber, legacy,
										   Storage::CommandExecutionType::COMMAND_EXECUTED),
			  "could not seed an executed legacy upgrade");

		Check(StorageService()->SetCommandTimedOut(legacy.UUID), "could not time out the legacy upgrade");
		const auto expired = CommandRecord(legacy.UUID);
		const auto response = Upgrade(serial, OnlineOnly + When(0));
		ExpectUpgradeResult(response, connection->WaitForFrame(), "completed");
		const auto prior = CommandRecord(legacy.UUID);
		Check(prior.Status == "timedout" && prior.Executed == expired.Executed && prior.Completed == 0 &&
				  CommandHistory(serial).size() == 2 && connection->FrameCount() == 1,
			  "acknowledged upgrade must preserve the earlier legacy upgrade");
	}

	void TestOverlappingRequests(Gateway &gateway) {
		const std::string serial = "020000000100";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::Confirm, "");
		HttpResponse first;
		Worker request([&] { first = Upgrade(serial, OnlineOnly); });
		const auto frame = connection->WaitForFrame();
		const auto online = Upgrade(serial, OnlineOnly);
		const auto legacy = Upgrade(serial, When(Utils::Now() + 3600));
		const auto historyWhileWaiting = CommandHistory(serial);
		connection->Respond(frame);
		request.Finish();

		ExpectGatewayError(online, 1145);
		ExpectGatewayError(legacy, 1145);
		Check(connection->FrameCount() == 1 && historyWhileWaiting.empty(),
			  "overlapping requests must not dispatch or create pending commands");
		ExpectUpgradeResult(first, frame, "completed");

		const auto next = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(next, connection->WaitForFrame(1), "completed");
		Check(CommandHistory(serial).size() == 2, "both acknowledged commands must be recorded");
	}

	void TestSchedulerOverlap(Gateway &gateway) {
		const std::string serial = "020000000101";
		CreateDevice(serial);
		const auto uuid = ExpectPending(Upgrade(serial), 0);
		auto connection = gateway.Connect(serial, Send::Hold, "");
		Worker scheduler([] {
			Poco::Timer timer;
			CommandManager()->onCommandRunnerTimer(timer);
		});
		const auto frame = connection->WaitForFrame();
		const auto response = Upgrade(serial, OnlineOnly);
		const auto historyWhileSending = CommandHistory(serial);
		connection->Release();
		scheduler.Finish();
		// The scheduler records the send before its device reply completes the legacy upgrade.
		WaitForCommandStatus(uuid, "executed");
		connection->Respond(frame);

		ExpectGatewayError(response, 1145);
		Check(connection->FrameCount() == 1 && historyWhileSending.size() == 1 &&
				  historyWhileSending.front().UUID == uuid && historyWhileSending.front().Status == "pending",
			  "the scheduler must send only the pending legacy upgrade during overlap");
		WaitForCommandStatus(uuid, "completed");
		const auto next = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(next, connection->WaitForFrame(1), "completed");
		Check(CommandHistory(serial).size() == 2,
			  "scheduler overlap must preserve both upgrade outcomes");
	}

	void TestAcknowledgementTimeout(Gateway &gateway) {
		const std::string serial = "020000000102";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::Confirm, "");
		HttpResponse response;
		Worker request([&] { response = Upgrade(serial, OnlineOnly + When(0)); });
		const auto frame = connection->WaitForFrame();
		Check(CommandHistory(serial).empty(),
			  "sent upgrade must not enter the queue while awaiting acknowledgement");
		request.Finish();

		const auto timedOut = ExpectUpgradeResult(response, frame, "timedout");
		Check(frame.acknowledgementWait == 1s && timedOut.Completed >= timedOut.Executed + 1 &&
				  connection->FrameCount() == 1 &&
				  CommandHistory(serial).size() == 1,
			  "timeout must preserve the initial send time with a single terminal record");
		connection->Respond(frame);
		const auto next = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(next, connection->WaitForFrame(1), "completed");
		const auto prior = CommandRecord(timedOut.UUID);
		Check(prior.Status == "timedout" && prior.Executed == timedOut.Executed &&
				  prior.Completed == timedOut.Completed && CommandHistory(serial).size() == 2,
			  "late acknowledgement must leave the prior timeout intact");
	}

	void TestMduConfigureLifecycle(Gateway &gateway) {
		const std::string serial = "020000000199";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial, Send::Manual, "");

		auto runConfigure = [&](const std::string &query,
								const std::function<std::string(const Frame &)> &makeReply) {
			const auto frameIndex = connection->FrameCount();
			HttpResponse resp{};
			Worker post([&] {
				resp = Post(serial, "configure", ConfigureOptions + When(0), query);
			});
			try {
				const auto frame = connection->WaitForFrame(frameIndex);
				const auto targetUUID =
					frame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
				connection->Respond(frame, makeReply(frame));
				post.Finish();
				return std::pair{resp, targetUUID};
			} catch (const std::exception &e) {
				post.Finish();
				std::ostringstream os;
				if (resp.body)
					resp.body->stringify(os);
				throw std::runtime_error(std::string(e.what()) + " (http=" +
										 std::to_string(static_cast<int>(resp.status)) +
										 " body=" + os.str() + ")");
			}
		};

		// 1. error == 0 promotes Devices and completes command.
		const auto [okResp, okUUID] = runConfigure("", [](const Frame &f) { return ConfigureReply(f, 0, "Applied"); });
		Check(okResp.status == OK && okResp.body->getValue<std::string>("status") == "completed" &&
				  okResp.body->getValue<std::uint64_t>("errorCode") == 0 &&
				  DeviceRecord(serial).UUID == okUUID && DeviceRecord(serial).pendingUUID == 0,
			  "error==0 configure must complete and promote Devices");

		// 2. Single-winner transition guard: re-running CompleteConfigureRecord must not overwrite.
		const auto okCmdUUID = okResp.body->getValue<std::string>("UUID");
		bool transitioned = true;
		Check(StorageService()->CompleteConfigureRecord(okCmdUUID, Utils::Now() + 5, 2, "late", "{}",
														"failed", 1.0, transitioned) &&
				  !transitioned && CommandRecord(okCmdUUID).Status == "completed" &&
				  CommandRecord(okCmdUUID).ErrorCode == 0,
			  "CompleteConfigureRecord must not overwrite a terminal configure record");

		// 3. error == 2 (non-strict) keeps HTTP 200 completed with ErrorCode=2 and clears pending without promoting.
		const auto prevUUID = DeviceRecord(serial).UUID;
		const auto [rejResp, rejUUID] = runConfigure("", [](const Frame &f) { return ConfigureReply(f, 2, "Rejected"); });
		Check(rejUUID != prevUUID && rejResp.status == OK &&
				  rejResp.body->getValue<std::string>("status") == "completed" &&
				  rejResp.body->getValue<std::uint64_t>("errorCode") == 2 &&
				  DeviceRecord(serial).UUID == prevUUID && DeviceRecord(serial).pendingUUID == 0,
			  "error==2 configure must clear pending without promoting Devices");

		// 4. error == 1 with StrictConfigure=true persists failed (ErrorCode=1) while promoting Devices.
		{
			GWObjects::CommandDetails strictCmd;
			strictCmd.UUID = MicroServiceCreateUUID();
			strictCmd.SerialNumber = serial;
			strictCmd.Command = uCentralProtocol::CONFIGURE;
			strictCmd.SubmittedBy = "test";
			Poco::JSON::Object strictParams;
			Check(StorageService()->QueueConfigureCommand(strictCmd, R"({"uuid":1})", strictParams) &&
					  StorageService()->StartConfigureDispatch(strictCmd.UUID),
				  "could not stage strict configure");
			std::string strictBusy;
			APCommands::Commands strictBusyCmd = APCommands::Commands::unknown;
			auto strictRes = CommandManager()->ReserveCommand(serial, strictCmd.UUID,
															  APCommands::Commands::configure,
															  strictBusy, strictBusyCmd);
			Check(static_cast<bool>(strictRes), "could not reserve strict configure");
			const auto strictFrameIdx = connection->FrameCount();
			bool strictSent = false;
			auto strictPromise = CommandManager()->PostCommand(
				CommandManager()->Next_RPC_ID(), APCommands::Commands::configure, serial,
				uCentralProtocol::CONFIGURE, strictParams, strictCmd.UUID, strictSent, true, false,
				5000ms, false, true);
			Check(strictSent && strictPromise != nullptr, "could not send strict configure");
			StorageService()->MarkConfigureSent(strictCmd.UUID);
			auto strictFuture = strictPromise->get_future();
			const auto strictFrame = connection->WaitForFrame(strictFrameIdx);
			const auto strictUUID =
				strictFrame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
			connection->Respond(strictFrame, ConfigureReply(strictFrame, 1, "Partial"));
			Check(strictFuture.wait_for(5s) == std::future_status::ready,
				  "strict configure promise did not resolve");
			const auto strictRecord = CommandRecord(strictCmd.UUID);
			Check(strictRecord.Status == "failed" && strictRecord.ErrorCode == 1 &&
					  DeviceRecord(serial).UUID == strictUUID && DeviceRecord(serial).pendingUUID == 0,
				  "strict error==1 configure must persist failed while promoting Devices");
		}

		// 5. Identity mismatch (wrong uuid with error==0) fails closed without promoting Devices.
		const auto beforeMismatch = DeviceRecord(serial).UUID;
		const auto [mismatchResp, mismatchUUID] = runConfigure("", [](const Frame &f) {
			const auto params = f.payload->getObject("params");
			const auto s = params->getValue<std::string>("serial");
			const auto u = params->getValue<std::uint64_t>("uuid") - 1;
			return R"({"result":{"serial":")" + s + R"(","uuid":)" + std::to_string(u) +
				   R"(,"status":{"error":0,"text":"ok"}}})";
		});
		Check(mismatchUUID != beforeMismatch &&
				  mismatchResp.body->getValue<std::string>("status") == "failed" &&
				  mismatchResp.body->getValue<std::uint64_t>("errorCode") == 1 &&
				  DeviceRecord(serial).UUID == beforeMismatch && DeviceRecord(serial).pendingUUID == 0,
			  "mismatched uuid configure reply must fail closed and clear pending");

		// 6. Top-level JSON-RPC error fails closed without promoting Devices.
		const auto beforeRpcErr = DeviceRecord(serial).UUID;
		const auto [rpcErrResp, rpcErrUUID] = runConfigure("", [](const Frame &) {
			return R"({"error":{"code":-32602,"message":"Invalid params"}})";
		});
		Check(rpcErrUUID != beforeRpcErr &&
				  rpcErrResp.body->getValue<std::string>("status") == "failed" &&
				  rpcErrResp.body->getValue<std::uint64_t>("errorCode") == 1 &&
				  rpcErrResp.body->getValue<std::string>("errorText").find("Invalid params") != std::string::npos &&
				  DeviceRecord(serial).UUID == beforeRpcErr && DeviceRecord(serial).pendingUUID == 0,
			  "top-level JSON-RPC error must fail closed with sanitized errorText");

		// 7. SetCommandTimedOut on dispatched configure transitions once and preserves Executed.
		GWObjects::CommandDetails queued;
		queued.UUID = MicroServiceCreateUUID();
		queued.SerialNumber = serial;
		queued.Command = uCentralProtocol::CONFIGURE;
		queued.SubmittedBy = "test";
		Poco::JSON::Object params;
		Check(StorageService()->QueueConfigureCommand(queued, R"({"uuid":1})", params) &&
				  StorageService()->StartConfigureDispatch(queued.UUID),
			  "could not stage configure for timeout test");
		StorageService()->MarkConfigureSent(queued.UUID);
		const auto beforeTimeout = CommandRecord(queued.UUID);
		Check(StorageService()->SetCommandTimedOut(queued.UUID), "SetCommandTimedOut failed");
		const auto afterTimeout = CommandRecord(queued.UUID);
		Check(afterTimeout.Status == "timedout" && afterTimeout.Executed == beforeTimeout.Executed &&
				  afterTimeout.Completed > 0,
			  "SetCommandTimedOut must transition configure to timedout preserving Executed");
		Check(StorageService()->SetCommandTimedOut(queued.UUID) &&
				  CommandRecord(queued.UUID).Completed == afterTimeout.Completed,
			  "SetCommandTimedOut must be idempotent for already-timedout configure");

		// 8. Stale A-after-B ResolveConfigureAcknowledgement must not mutate newer staged B.
		GWObjects::CommandDetails cmdB;
		cmdB.UUID = MicroServiceCreateUUID();
		cmdB.SerialNumber = serial;
		cmdB.Command = uCentralProtocol::CONFIGURE;
		cmdB.SubmittedBy = "test";
		Poco::JSON::Object paramsB;
		Check(StorageService()->QueueConfigureCommand(cmdB, R"({"uuid":1})", paramsB),
			  "could not stage newer configure B");
		const auto stagedB = DeviceRecord(serial);
		StorageService()->ResolveConfigureAcknowledgement(serial, "stale-cmd-A",
														 stagedB.pendingUUID - 1, true, true);
		StorageService()->ResolveConfigureAcknowledgement(serial, "stale-cmd-A",
														 stagedB.pendingUUID, false, true);
		const auto afterStale = DeviceRecord(serial);
		Check(afterStale.UUID == stagedB.UUID &&
				  afterStale.pendingUUID == stagedB.pendingUUID &&
				  afterStale.pendingConfigurationCmd == cmdB.UUID &&
				  afterStale.pendingConfiguration == stagedB.pendingConfiguration,
			  "stale ResolveConfigureAcknowledgement for A must leave newer staged B untouched");

		// 9. compress_cmd=true configure reads uncompressed CommandList.Details UUID and promotes Devices.
		std::string compSerial = "020000000200";
		CreateDevice(compSerial);
		auto capsJson =
			Parse(R"({"compatible":"test","model":"test","platform":"ap","compress_cmd":true})");
		Config::Capabilities caps(capsJson);
		auto capSess = StorageService()->StartSession();
		Check(StorageService()->UpdateDeviceCapabilities(capSess, compSerial, caps),
			  "could not set compress_cmd capability");
		auto compConn = gateway.Connect(compSerial, Send::Manual, "");
		HttpResponse compResp{};
		Worker compPost([&] {
			compResp = Post(compSerial, "configure", ConfigureOptions + When(0));
		});
		const auto compFrame = compConn->WaitForFrame(0);
		const auto compParams = compFrame.payload->getObject("params");
		Check(compParams->has(uCentralProtocol::COMPRESS_64),
			  "compress_cmd=true must send compressed params over the wire");
		std::string uncompressedParams;
		Check(Utils::ExtractBase64CompressedData(
				  compParams->getValue<std::string>(uCentralProtocol::COMPRESS_64),
				  uncompressedParams,
				  compParams->getValue<std::uint64_t>(uCentralProtocol::COMPRESS_SZ)),
			  "could not decompress wire configure params");
		const auto compTargetUUID = Parse(uncompressedParams)->getValue<std::uint64_t>("uuid");
		compConn->Respond(compFrame,
						  R"({"result":{"serial":")" + compSerial + R"(","uuid":)" +
							  std::to_string(compTargetUUID) +
							  R"(,"status":{"error":0,"text":"Compressed OK"}}})");
		compPost.Finish();
		Check(compResp.status == OK &&
				  compResp.body->getValue<std::string>("status") == "completed" &&
				  compResp.body->getValue<std::uint64_t>("errorCode") == 0 &&
				  DeviceRecord(compSerial).UUID == compTargetUUID &&
				  DeviceRecord(compSerial).pendingUUID == 0,
			  "compress_cmd=true configure must extract Details.uuid and promote Devices");

		// 10. Sync configure wait timeout returns HTTP 200 pending without promoting Devices.
		auto &appCfg = Poco::Util::Application::instance().config();
		appCfg.setInt("configure.timeout", 150);
		const auto beforeWaitTimeout = DeviceRecord(compSerial).UUID;
		HttpResponse timeoutResp{};
		Worker timeoutPost([&] {
			timeoutResp = Post(compSerial, "configure", ConfigureOptions + When(0));
		});
		const auto ignoredFrame = compConn->WaitForFrame(1);
		(void)ignoredFrame;
		timeoutPost.Finish();
		appCfg.remove("configure.timeout");
		const auto afterWaitTimeout = DeviceRecord(compSerial);
		Check(timeoutResp.status == OK &&
				  timeoutResp.body->getValue<std::string>("status") == "pending" &&
				  timeoutResp.body->getValue<std::uint64_t>("executed") > 0 &&
				  timeoutResp.body->getValue<std::uint64_t>("completed") == 0 &&
				  afterWaitTimeout.UUID == beforeWaitTimeout &&
				  afterWaitTimeout.pendingUUID > beforeWaitTimeout,
			  "sync configure timeout must return 200 pending without promoting Devices");

		// 11. Queued upgrade receiving top-level JSON-RPC error must NOT be marked completed.
		std::string upgSerial = "020000000201";
		CreateDevice(upgSerial);
		auto upgConn = gateway.Connect(upgSerial, Send::Manual, "");
		GWObjects::CommandDetails upgCmd;
		upgCmd.UUID = MicroServiceCreateUUID();
		upgCmd.SerialNumber = upgSerial;
		upgCmd.Command = uCentralProtocol::UPGRADE;
		upgCmd.SubmittedBy = "test";
		upgCmd.Submitted = Utils::Now();
		upgCmd.Details =
			R"({"serial":")" + upgSerial + R"(","uri":"https://example.test/firmware.bin","when":0})";
		Check(StorageService()->AddCommand(upgCmd.SerialNumber, upgCmd,
										   Storage::CommandExecutionType::COMMAND_PENDING),
			  "could not queue upgrade for JSON-RPC error regression test");
		RunScheduler();
		const auto upgFrame = upgConn->WaitForFrame(0);
		upgConn->Respond(upgFrame, R"({"error":{"code":-32602,"message":"Invalid parameters"}})");
		Poco::Thread::sleep(200);
		const auto upgAfter = CommandRecord(upgCmd.UUID);
		Check(upgAfter.Status == "executed" && upgAfter.Completed == 0,
			  "queued upgrade receiving top-level JSON-RPC error must not be marked completed");

		// 12a. F14/F23: Configure A then competing configure B (deterministic reserve checkpoint).
		{
			std::string f14Serial = "020000000202";
			CreateDevice(f14Serial);
			auto f14Conn = gateway.Connect(f14Serial, Send::Manual, "");
			GWObjects::CommandDetails cmdA;
			cmdA.UUID = MicroServiceCreateUUID();
			cmdA.SerialNumber = f14Serial;
			cmdA.Command = uCentralProtocol::CONFIGURE;
			cmdA.SubmittedBy = "test";
			Poco::JSON::Object paramsA;
			Check(StorageService()->QueueConfigureCommand(cmdA, R"({"uuid":1})", paramsA),
				  "could not queue configure A");
			const auto configA = DeviceRecord(f14Serial).pendingConfiguration;
			RunScheduler();
			const auto frameA = f14Conn->WaitForFrame(0);
			const auto uuidA =
				frameA.payload->getObject("params")->getValue<std::uint64_t>("uuid");

			Poco::Event reachedResolve;
			Poco::Event releaseResolve;
			Poco::Event reachedReserveB;
			HttpResponse respB{};
			std::optional<Worker> postB;
			struct HookGuard {
				Poco::Event &Release;
				~HookGuard() {
					Release.set();
					CommandManager()->SetConfigureResolveHookForTest(nullptr);
					CommandManager()->SetReserveHookForTest(nullptr);
				}
			} guard{releaseResolve};

			CommandManager()->SetConfigureResolveHookForTest([&] {
				reachedResolve.set();
				Check(releaseResolve.tryWait(5000), "F14/F23 resolve hook timed out");
			});
			CommandManager()->SetReserveHookForTest([&](const std::string &s) {
				if (s == f14Serial) {
					reachedReserveB.set();
				}
			});

			f14Conn->Respond(frameA, ConfigureReply(frameA, 0, "Applied A"));
			Check(reachedResolve.tryWait(5000), "configure A did not reach resolve hook");
			Check(CommandManager()->IsLockedForTest(),
				  "A must still hold LocalMutex_ at the post-commit/pre-resolution checkpoint");
			Check(CommandRecord(cmdA.UUID).Status == "completed" &&
					  DeviceRecord(f14Serial).pendingUUID == uuidA,
				  "A must commit CommandList before resolving Devices");

			postB.emplace([&] {
				respB = Post(f14Serial, "configure", ConfigureOptions + When(0));
			});
			Check(reachedReserveB.tryWait(5000), "configure B did not reach ReserveCommand");
			Check(CommandManager()->IsLockedForTest() && f14Conn->FrameCount() == 1 &&
					  DeviceRecord(f14Serial).pendingUUID == uuidA,
				  "configure B must block on LocalMutex_ without staging or sending");

			CommandManager()->SetReserveHookForTest(nullptr);
			releaseResolve.set();

			const auto frameB = f14Conn->WaitForFrame(1);
			Check(frameB.payload->getValue<std::string>("method") == "configure",
				  "expected configure frame for B");
			const auto uuidB =
				frameB.payload->getObject("params")->getValue<std::uint64_t>("uuid");
			Check(uuidB != uuidA && DeviceRecord(f14Serial).UUID == uuidA &&
					  DeviceRecord(f14Serial).Configuration == configA,
				  "A must be current with distinct B UUID before replying to B");

			f14Conn->Respond(frameB, ConfigureReply(frameB, 2, "Rejected B"));
			postB->Finish();
			Check(respB.status == OK && respB.body->getValue<std::string>("status") == "completed" &&
					  respB.body->getValue<std::uint64_t>("errorCode") == 2,
				  "rejected B must return non-strict 200 completed with errorCode=2");
			const auto recB = CommandRecord(respB.body->getValue<std::string>("UUID"));
			const auto finalDev = DeviceRecord(f14Serial);
			Check(recB.Status == "completed" && recB.ErrorCode == 2 &&
					  finalDev.UUID == uuidA && finalDev.Configuration == configA &&
					  finalDev.pendingUUID == 0 && finalDev.pendingConfiguration.empty() &&
					  finalDev.pendingConfigurationCmd.empty(),
				  "A must stay current and B pending fields must clear after B rejects");
		}

		// 12b. F14/F23: Configure A then competing online-only upgrade (deterministic).
		{
			std::string f14UpgSerial = "020000000207";
			CreateDevice(f14UpgSerial);
			auto f14UpgConn = gateway.Connect(f14UpgSerial, Send::Manual, "");
			GWObjects::CommandDetails cmdA;
			cmdA.UUID = MicroServiceCreateUUID();
			cmdA.SerialNumber = f14UpgSerial;
			cmdA.Command = uCentralProtocol::CONFIGURE;
			cmdA.SubmittedBy = "test";
			Poco::JSON::Object paramsA;
			Check(StorageService()->QueueConfigureCommand(cmdA, R"({"uuid":1})", paramsA),
				  "could not queue configure A for upgrade test");
			RunScheduler();
			const auto frameA = f14UpgConn->WaitForFrame(0);
			const auto uuidA =
				frameA.payload->getObject("params")->getValue<std::uint64_t>("uuid");

			Poco::Event reachedResolve;
			Poco::Event releaseResolve;
			Poco::Event reachedReserveUpg;
			HttpResponse respUpg{};
			std::optional<Worker> postUpg;
			struct HookGuard {
				Poco::Event &Release;
				~HookGuard() {
					Release.set();
					CommandManager()->SetConfigureResolveHookForTest(nullptr);
					CommandManager()->SetReserveHookForTest(nullptr);
				}
			} guard{releaseResolve};

			CommandManager()->SetConfigureResolveHookForTest([&] {
				reachedResolve.set();
				Check(releaseResolve.tryWait(5000), "F14/F23 upgrade resolve hook timed out");
			});
			CommandManager()->SetReserveHookForTest([&](const std::string &s) {
				if (s == f14UpgSerial) {
					reachedReserveUpg.set();
				}
			});

			f14UpgConn->Respond(frameA, ConfigureReply(frameA, 0, "Applied A"));
			Check(reachedResolve.tryWait(5000), "configure A did not reach resolve hook");
			Check(CommandManager()->IsLockedForTest(),
				  "A must still hold LocalMutex_ before upgrade reservation");

			postUpg.emplace([&] { respUpg = Upgrade(f14UpgSerial, OnlineOnly); });
			Check(reachedReserveUpg.tryWait(5000), "upgrade did not reach ReserveCommand");
			Check(CommandManager()->IsLockedForTest() && f14UpgConn->FrameCount() == 1,
				  "upgrade must block on LocalMutex_ and not send while A is finalizing");

			CommandManager()->SetReserveHookForTest(nullptr);
			releaseResolve.set();

			const auto upgFrame = f14UpgConn->WaitForFrame(1);
			f14UpgConn->Respond(upgFrame);
			postUpg->Finish();
			ExpectUpgradeResult(respUpg, upgFrame, "completed");
			Check(DeviceRecord(f14UpgSerial).UUID == uuidA &&
					  DeviceRecord(f14UpgSerial).pendingUUID == 0,
				  "A must remain current after subsequent online-only upgrade succeeds");
		}

		// 13. F14/F26/F29: Waiter is notified immediately after unlock BEFORE Kafka publication,
		//     hook state uses shared_ptr & drains in-flight callbacks, HTTP strict=true 400
		//     mapping is verified while Kafka is paused, and async commands still publish.
		{
			std::string s1 = "020000000203";
			std::string s2 = "020000000204";
			CreateDevice(s1);
			CreateDevice(s2);
			auto c1 = gateway.Connect(s1, Send::Manual, "");

			auto &appCfg = Poco::Util::Application::instance().config();
			appCfg.setInt("configure.timeout", 300);

			struct KafkaPauseState {
				Poco::Event Reached;
				Poco::Event Release;
				Poco::Event Done;
				std::atomic<int> InFlight{0};
				std::atomic<bool> Completed{false};
			};
			struct KafkaHookGuard {
				std::shared_ptr<KafkaPauseState> State;
				~KafkaHookGuard() {
					State->Release.set();
					if (State->InFlight.load(std::memory_order_acquire) > 0) {
						(void)State->Done.tryWait(5000);
					}
					CommandManager()->SetConfigureKafkaHookForTest(nullptr);
					CommandManager()->SetConfigureKafkaCompleteHookForTest(nullptr);
				}
			};

			auto runPausedKafkaSync = [&](int errCode, const std::string &msg, bool expectedPromoted) {
				auto state = std::make_shared<KafkaPauseState>();
				KafkaHookGuard kGuard{state};

				CommandManager()->SetConfigureKafkaHookForTest([state] {
					state->InFlight.fetch_add(1, std::memory_order_acq_rel);
					state->Reached.set();
					(void)state->Release.tryWait(5000);
				});
				CommandManager()->SetConfigureKafkaCompleteHookForTest([state](const std::string &) {
					state->Completed.store(true, std::memory_order_release);
					state->InFlight.fetch_sub(1, std::memory_order_acq_rel);
					state->Done.set();
				});

				const auto idx = c1->FrameCount();
				const auto prevUUID = DeviceRecord(s1).UUID;
				HttpResponse resp{};
				Worker p([&] { resp = Post(s1, "configure", ConfigureOptions + When(0)); });
				const auto frame = c1->WaitForFrame(idx);
				const auto targetUUID =
					frame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
				c1->Respond(frame, ConfigureReply(frame, errCode, msg));
				Check(state->Reached.tryWait(5000), "configure did not reach Kafka hook");

				// F26: HTTP waiter MUST complete while Kafka is still paused.
				p.Finish();
				Check(resp.status == OK &&
						  resp.body->getValue<std::string>("status") == "completed" &&
						  resp.body->getValue<std::uint64_t>("errorCode") ==
							  static_cast<std::uint64_t>(errCode),
					  "HTTP waiter must complete with persisted status while Kafka is paused");
				const auto dev = DeviceRecord(s1);
				Check(dev.pendingUUID == 0 &&
						  dev.UUID == (expectedPromoted ? targetUUID : prevUUID),
					  "Devices state must be finalized before Kafka releases");

				// Unrelated device can reserve LocalMutex_ while Kafka is paused.
				std::string busy2;
				APCommands::Commands busyCmd2 = APCommands::Commands::unknown;
				auto res2 = CommandManager()->ReserveCommand(
					s2, "other-dev-cmd", APCommands::Commands::configure, busy2, busyCmd2);
				Check(static_cast<bool>(res2),
					  "another device must acquire LocalMutex_ while Kafka is paused");

				state->Release.set();
				Check(state->Done.tryWait(5000) && state->Completed.load(),
					  "Kafka publication did not finish cleanly after release");
			};

			runPausedKafkaSync(0, "Applied", true);
			runPausedKafkaSync(2, "Rejected", false);

			// Strict ?strict=true error == 2 through the normal Post() HTTP handler:
			// HTTP 400 failed, errorCode=2 while Kafka is still paused.
			{
				ConfigurationValidator()->Start();
				struct ValidatorGuard {
					~ValidatorGuard() { ConfigurationValidator()->Stop(); }
				} valGuard;

				auto state = std::make_shared<KafkaPauseState>();
				KafkaHookGuard kGuard{state};
				CommandManager()->SetConfigureKafkaHookForTest([state] {
					state->InFlight.fetch_add(1, std::memory_order_acq_rel);
					state->Reached.set();
					(void)state->Release.tryWait(5000);
				});
				CommandManager()->SetConfigureKafkaCompleteHookForTest([state](const std::string &) {
					state->Completed.store(true, std::memory_order_release);
					state->InFlight.fetch_sub(1, std::memory_order_acq_rel);
					state->Done.set();
				});

				const std::string validStrictCfg =
					R"({"uuid":1,"interfaces":[{"name":"WAN","role":"upstream","ethernet":[{"select-ports":["WAN*"]}],"ipv4":{"addressing":"dynamic"}},{"name":"LAN","role":"downstream","ethernet":[{"select-ports":["LAN*"]}],"ipv4":{"addressing":"static","subnet":"192.168.1.1/24","dhcp":{"lease-first":10,"lease-count":100,"lease-time":"6h"}}}],"metrics":{"health":{"interval":120},"statistics":{"interval":60,"types":["ssids","lldp","clients"]}},"radios":[{"band":"2G","channel":"auto","channel-mode":"HE","country":"CA"}],"services":{"ssh":{"port":22}}})";
				Poco::JSON::Object strictBodyWrap;
				strictBodyWrap.set("UUID", 1);
				strictBodyWrap.set("configuration", validStrictCfg);
				std::ostringstream strictWrapOs;
				strictBodyWrap.stringify(strictWrapOs);
				const auto wrapStr = strictWrapOs.str();
				// Trim outer '{' and '}' to match Post() options format
				const std::string strictOptions =
					"," + wrapStr.substr(1, wrapStr.size() - 2);

				const auto idx = c1->FrameCount();
				const auto beforeDev = DeviceRecord(s1);
				HttpResponse strictResp{};
				Worker strictWorker([&] {
					strictResp = Post(s1, "configure", strictOptions + When(0), "?strict=true");
				});
				const auto frame = c1->WaitForFrame(idx);
				c1->Respond(frame, ConfigureReply(frame, 2, "Strict reject"));
				Check(state->Reached.tryWait(5000), "strict configure did not reach Kafka hook");
				strictWorker.Finish();

				Check(!state->Completed.load(std::memory_order_acquire),
					  "Kafka publication finished before strict HTTP assertions");
				Check(strictResp.status == BadRequest &&
						  strictResp.body->getValue<std::string>("status") == "failed" &&
						  strictResp.body->getValue<std::uint64_t>("errorCode") == 2,
					  "strict ?strict=true error=2 must return HTTP 400 failed before Kafka releases");
				const auto strictCmdUUID = strictResp.body->getValue<std::string>("UUID");
				const auto strictRec = CommandRecord(strictCmdUUID);
				const auto afterDev = DeviceRecord(s1);
				Check(strictRec.Status == "failed" && strictRec.ErrorCode == 2 &&
						  afterDev.UUID == beforeDev.UUID &&
						  afterDev.Configuration == beforeDev.Configuration &&
						  afterDev.pendingUUID == 0 && afterDev.pendingConfiguration.empty() &&
						  afterDev.pendingConfigurationCmd.empty(),
					  "strict ?strict=true error=2 must persist failed and clear pending without promoting");
				state->Release.set();
				Check(state->Done.tryWait(5000) && state->Completed.load(),
					  "strict Kafka publication did not finish cleanly");
			}

			// Async command without a waiter still publishes Kafka outcome, and guard drains
			// cleanly even if exited while paused.
			{
				auto state = std::make_shared<KafkaPauseState>();
				{
					KafkaHookGuard kGuard{state};
					CommandManager()->SetConfigureKafkaHookForTest([state] {
						state->InFlight.fetch_add(1, std::memory_order_acq_rel);
						state->Reached.set();
						(void)state->Release.tryWait(5000);
					});
					CommandManager()->SetConfigureKafkaCompleteHookForTest(
						[state](const std::string &) {
							state->Completed.store(true, std::memory_order_release);
							state->InFlight.fetch_sub(1, std::memory_order_acq_rel);
							state->Done.set();
						});
					GWObjects::CommandDetails asyncCmd;
					asyncCmd.UUID = MicroServiceCreateUUID();
					asyncCmd.SerialNumber = s1;
					asyncCmd.Command = uCentralProtocol::CONFIGURE;
					asyncCmd.SubmittedBy = "test";
					Poco::JSON::Object asyncParams;
					Check(StorageService()->QueueConfigureCommand(asyncCmd, R"({"uuid":1})",
																  asyncParams),
						  "could not queue async configure for F26");
					const auto idx = c1->FrameCount();
					RunScheduler();
					const auto asyncFrame = c1->WaitForFrame(idx);
					c1->Respond(asyncFrame, ConfigureReply(asyncFrame, 0, "Async OK"));
					Check(state->Reached.tryWait(5000),
						  "async configure without waiter must still reach Kafka publish");
					// Intentionally exit kGuard while callback is paused to verify bounded drain.
				}
				Check(state->Completed.load(),
					  "KafkaHookGuard must release and drain paused async callback on scope exit");
			}

			appCfg.remove("configure.timeout");
		}

		// 14. F17: Boundary-crossing UTF-8 diagnostics on error=1 and error=2 persist valid UTF-8.
		{
			std::string f17Serial = "020000000205";
			CreateDevice(f17Serial);
			auto f17Conn = gateway.Connect(f17Serial, Send::Manual, "");
			auto runF17Configure = [&](int errCode, const std::string &msg) {
				const auto idx = f17Conn->FrameCount();
				HttpResponse resp{};
				Worker post([&] {
					resp = Post(f17Serial, "configure", ConfigureOptions + When(0));
				});
				const auto frame = f17Conn->WaitForFrame(idx);
				const auto uuid =
					frame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
				f17Conn->Respond(frame, ConfigureReply(frame, errCode, msg));
				post.Finish();
				return std::pair{resp, uuid};
			};

			const std::string rupee = "\xE2\x82\xB9";
			const std::string boundaryMsg = std::string(511, 'x') + rupee;
			const auto [e1Resp, e1UUID] = runF17Configure(1, boundaryMsg);
			Check(e1Resp.status == OK && e1Resp.body->getValue<std::uint64_t>("errorCode") == 1 &&
					  e1Resp.body->getValue<std::string>("errorText") == std::string(511, 'x') &&
					  DeviceRecord(f17Serial).UUID == e1UUID &&
					  DeviceRecord(f17Serial).pendingUUID == 0,
				  "error==1 with boundary UTF-8 must truncate cleanly and promote Devices");

			const auto beforeE2 = DeviceRecord(f17Serial).UUID;
			const auto [e2Resp, e2UUID] = runF17Configure(2, boundaryMsg);
			Check(e2UUID != beforeE2 && e2Resp.status == OK &&
					  e2Resp.body->getValue<std::uint64_t>("errorCode") == 2 &&
					  e2Resp.body->getValue<std::string>("errorText") == std::string(511, 'x') &&
					  DeviceRecord(f17Serial).UUID == beforeE2 &&
					  DeviceRecord(f17Serial).pendingUUID == 0,
				  "error==2 with boundary UTF-8 must truncate cleanly without promoting Devices");
		}

		// 15. F22/F27: Kafka exceptions in Prepare, Serialize, Enqueue, and diagnostic logging are
		//     contained without crashing or leaking raw exception text, committed outcomes &
		//     waiter notifications remain intact, and timeout batches continue.
		{
			std::string f22Serial = "020000000206";
			CreateDevice(f22Serial);
			auto f22Conn = gateway.Connect(f22Serial, Send::Manual, "");

			struct CaptureChannel final : public Poco::Channel {
				std::mutex M;
				std::vector<std::string> Lines;
				void log(const Poco::Message &msg) override {
					std::lock_guard L(M);
					Lines.push_back(msg.getText());
				}
				std::string Joined() {
					std::lock_guard L(M);
					std::string Out;
					for (const auto &Line : Lines) {
						Out += Line;
						Out.push_back('\n');
					}
					return Out;
				}
				int CountLinesWithAll(const std::string &a, const std::string &b,
									  const std::string &c) {
					std::lock_guard L(M);
					int count = 0;
					for (const auto &Line : Lines) {
						if (Line.find(a) != std::string::npos &&
							Line.find(b) != std::string::npos &&
							Line.find(c) != std::string::npos) {
							++count;
						}
					}
					return count;
				}
				void Clear() {
					std::lock_guard L(M);
					Lines.clear();
				}
			};
			Poco::AutoPtr<CaptureChannel> capChannel(new CaptureChannel);
			auto &kafkaLogger = KafkaManager()->Logger();
			auto prevChannel = kafkaLogger.getChannel();
			auto prevLevel = kafkaLogger.getLevel();
			struct F29State {
				Poco::Event AllowStage;
				Poco::Event KafkaDone;
				std::mutex DoneMtx;
				std::string ExpectedCmdUUID;
				std::atomic<int> InjectCount{0};
			};
			auto f29State = std::make_shared<F29State>();
			f29State->AllowStage.set();

			struct LogRestoreGuard {
				Poco::Logger &Log;
				Poco::AutoPtr<Poco::Channel> PrevCh;
				int PrevLvl;
				std::shared_ptr<F29State> State;
				~LogRestoreGuard() {
					State->AllowStage.set();
					CommandManager()->SetConfigureKafkaCompleteHookForTest(nullptr);
					SetConfigureKafkaFailureHookForTest(nullptr);
					SetConfigureKafkaLogHookForTest(nullptr);
					Log.setChannel(PrevCh);
					Log.setLevel(PrevLvl);
				}
			} logGuard{kafkaLogger, prevChannel, prevLevel, f29State};
			kafkaLogger.setChannel(capChannel);
			kafkaLogger.setLevel(Poco::Message::PRIO_WARNING);

			auto runF22 = [&](ConfigureKafkaFailureStage failStage) {
				f29State->AllowStage.reset();
				f29State->KafkaDone.reset();
				f29State->InjectCount.store(0, std::memory_order_release);

				SetConfigureKafkaFailureHookForTest(
					[f29State, failStage](ConfigureKafkaFailureStage stage) {
						if (stage == failStage) {
							(void)f29State->AllowStage.tryWait(5000);
							f29State->InjectCount.fetch_add(1, std::memory_order_acq_rel);
							throw Poco::RuntimeException("SYNTHETIC_SECRET_MARKER_F27");
						}
					});
				CommandManager()->SetConfigureKafkaCompleteHookForTest(
					[f29State](const std::string &cmdUUID) {
						std::lock_guard L(f29State->DoneMtx);
						if (f29State->ExpectedCmdUUID.empty() ||
							cmdUUID == f29State->ExpectedCmdUUID) {
							f29State->KafkaDone.set();
						}
					});

				const auto idx = f22Conn->FrameCount();
				HttpResponse resp{};
				Worker post([&] {
					resp = Post(f22Serial, "configure", ConfigureOptions + When(0));
				});
				const auto frame = f22Conn->WaitForFrame(idx);
				const auto uuid =
					frame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
				f22Conn->Respond(frame, ConfigureReply(frame, 0, "Applied"));

				// F29: Let HTTP finish BEFORE the target Kafka stage proceeds.
				post.Finish();
				{
					std::lock_guard L(f29State->DoneMtx);
					f29State->ExpectedCmdUUID = resp.body->getValue<std::string>("UUID");
				}
				f29State->AllowStage.set();
				Check(f29State->KafkaDone.tryWait(5000),
					  "Kafka publication did not finish for " +
						  resp.body->getValue<std::string>("UUID"));
				Check(f29State->InjectCount.load(std::memory_order_acquire) == 1,
					  "intended command must hit injected failure exactly once");
				SetConfigureKafkaFailureHookForTest(nullptr);
				CommandManager()->SetConfigureKafkaCompleteHookForTest(nullptr);
				return std::pair{resp, uuid};
			};

			const auto [prepResp, prepUUID] = runF22(ConfigureKafkaFailureStage::Prepare);
			Check(prepResp.status == OK &&
					  prepResp.body->getValue<std::string>("status") == "completed" &&
					  DeviceRecord(f22Serial).UUID == prepUUID &&
					  DeviceRecord(f22Serial).pendingUUID == 0,
				  "Kafka prepare exception must not crash or lose committed state");

			const auto [serResp, serUUID] = runF22(ConfigureKafkaFailureStage::Serialize);
			Check(serResp.status == OK && serResp.body->getValue<std::string>("status") == "completed" &&
					  DeviceRecord(f22Serial).UUID == serUUID &&
					  DeviceRecord(f22Serial).pendingUUID == 0,
				  "Kafka serialize exception must not crash or lose committed state");

			const auto [enqResp, enqUUID] = runF22(ConfigureKafkaFailureStage::Enqueue);
			Check(enqResp.status == OK && enqResp.body->getValue<std::string>("status") == "completed" &&
					  DeviceRecord(f22Serial).UUID == enqUUID &&
					  DeviceRecord(f22Serial).pendingUUID == 0,
				  "Kafka enqueue exception must not crash or lose committed state");

			const auto captured = capChannel->Joined();
			const auto prepId = prepResp.body->getValue<std::string>("UUID");
			const auto serId = serResp.body->getValue<std::string>("UUID");
			const auto enqId = enqResp.body->getValue<std::string>("UUID");
			Check(captured.find("SYNTHETIC_SECRET_MARKER_F27") == std::string::npos,
				  "raw exception text must not leak into Kafka failure diagnostics");
			Check(capChannel->CountLinesWithAll(f22Serial, prepId, "prepare") == 1 &&
					  capChannel->CountLinesWithAll(f22Serial, serId, "serialize") == 1 &&
					  capChannel->CountLinesWithAll(f22Serial, enqId, "enqueue") == 1 &&
					  capChannel->CountLinesWithAll(f22Serial, prepId, "serialize") == 0,
				  "each Kafka failure record must match its own serial, commandUUID, and stage");

			// Diagnostic logging failure itself must not escape or retry.
			f29State->AllowStage.reset();
			f29State->KafkaDone.reset();
			f29State->InjectCount.store(0, std::memory_order_release);
			{
				std::lock_guard L(f29State->DoneMtx);
				f29State->ExpectedCmdUUID.clear();
			}
			SetConfigureKafkaFailureHookForTest([f29State](ConfigureKafkaFailureStage stage) {
				if (stage == ConfigureKafkaFailureStage::Serialize) {
					(void)f29State->AllowStage.tryWait(5000);
					f29State->InjectCount.fetch_add(1, std::memory_order_acq_rel);
					throw std::runtime_error("SYNTHETIC_SECRET_MARKER_F27");
				}
			});
			SetConfigureKafkaLogHookForTest(
				[]() { throw std::runtime_error("simulated log formatting failure"); });
			CommandManager()->SetConfigureKafkaCompleteHookForTest(
				[f29State](const std::string &) { f29State->KafkaDone.set(); });
			const auto [logFailResp, logFailUUID] = [&]() {
				const auto idx = f22Conn->FrameCount();
				HttpResponse resp{};
				Worker post([&] {
					resp = Post(f22Serial, "configure", ConfigureOptions + When(0));
				});
				const auto frame = f22Conn->WaitForFrame(idx);
				const auto uuid =
					frame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
				f22Conn->Respond(frame, ConfigureReply(frame, 0, "Applied"));
				post.Finish();
				f29State->AllowStage.set();
				Check(f29State->KafkaDone.tryWait(5000),
					  "logging failure Kafka handling did not complete");
				return std::pair{resp, uuid};
			}();
			SetConfigureKafkaFailureHookForTest(nullptr);
			SetConfigureKafkaLogHookForTest(nullptr);
			CommandManager()->SetConfigureKafkaCompleteHookForTest(nullptr);
			Check(f29State->InjectCount.load(std::memory_order_acquire) == 1 &&
					  logFailResp.status == OK && DeviceRecord(f22Serial).UUID == logFailUUID,
				  "secondary logging failure must not escape or trigger retry");

			// Subsequent normal command succeeds and completes Kafka BEFORE installing next hooks.
			f29State->KafkaDone.reset();
			CommandManager()->SetConfigureKafkaCompleteHookForTest(
				[f29State](const std::string &) { f29State->KafkaDone.set(); });
			const auto nextIdx = f22Conn->FrameCount();
			HttpResponse nextResp{};
			Worker nextPost([&] {
				nextResp = Post(f22Serial, "configure", ConfigureOptions + When(0));
			});
			const auto nextFrame = f22Conn->WaitForFrame(nextIdx);
			const auto nextUUID =
				nextFrame.payload->getObject("params")->getValue<std::uint64_t>("uuid");
			f22Conn->Respond(nextFrame, ConfigureReply(nextFrame, 0, "Applied"));
			nextPost.Finish();
			Check(f29State->KafkaDone.tryWait(5000),
				  "subsequent normal command did not finish Kafka processing");
			CommandManager()->SetConfigureKafkaCompleteHookForTest(nullptr);
			Check(nextResp.status == OK && DeviceRecord(f22Serial).UUID == nextUUID,
				  "next command must succeed after contained Kafka failure");

			// Suppression check: emit_non_success=false skips Serialize/Enqueue with zero failure logs.
			capChannel->Clear();
			auto &cfg = Poco::Util::Application::instance().config();
			cfg.setBool("configure.kafka.emit_non_success", false);
			std::atomic<bool> reachedSerializeOrEnqueue{false};
			SetConfigureKafkaFailureHookForTest(
				[&reachedSerializeOrEnqueue](ConfigureKafkaFailureStage stage) {
					if (stage == ConfigureKafkaFailureStage::Serialize ||
						stage == ConfigureKafkaFailureStage::Enqueue) {
						reachedSerializeOrEnqueue.store(true, std::memory_order_release);
					}
				});
			EmitConfigureTimeoutKafkaEvent(f22Serial, Utils::Now(), "suppressed-cmd", 12345);
			SetConfigureKafkaFailureHookForTest(nullptr);
			cfg.remove("configure.kafka.emit_non_success");
			Check(!reachedSerializeOrEnqueue.load(std::memory_order_acquire) &&
					  capChannel->Joined().empty(),
				  "emit_non_success=false must suppress non-success Kafka without failure logs");

			// Timeout batch continuation: failure on 1st item must not stop 2nd item.
			std::atomic<int> timeoutAttempts{0};
			SetConfigureKafkaFailureHookForTest([&timeoutAttempts](ConfigureKafkaFailureStage stage) {
				if (stage == ConfigureKafkaFailureStage::Enqueue) {
					if (timeoutAttempts.fetch_add(1, std::memory_order_acq_rel) == 0) {
						throw std::runtime_error("Simulated timeout enqueue failure");
					}
				}
			});
			GWObjects::CommandDetails t1, t2;
			t1.UUID = MicroServiceCreateUUID();
			t2.UUID = MicroServiceCreateUUID();
			t1.SerialNumber = t2.SerialNumber = f22Serial;
			t1.Command = t2.Command = uCentralProtocol::CONFIGURE;
			t1.SubmittedBy = t2.SubmittedBy = "test";
			t1.Submitted = t2.Submitted = Utils::Now() - CommandManager()->CommandTimeout() - 10;
			t1.Executed = t2.Executed = t1.Submitted;
			t1.Details = t2.Details = R"({"serial":")" + f22Serial + R"(","uuid":999,"when":0,"config":{"uuid":999}})";
			Check(StorageService()->AddCommand(f22Serial, t1,
											   Storage::CommandExecutionType::COMMAND_EXECUTED, true) &&
					  StorageService()->AddCommand(
						  f22Serial, t2, Storage::CommandExecutionType::COMMAND_EXECUTED, true),
				  "could not seed timedout configure commands");
			StorageService()->RemoveTimedOutCommands();
			SetConfigureKafkaFailureHookForTest(nullptr);
			Check(CommandRecord(t1.UUID).Status == "timedout" &&
					  CommandRecord(t2.UUID).Status == "timedout" &&
					  timeoutAttempts.load(std::memory_order_acquire) == 2,
				  "timeout batch must commit both commands and attempt Kafka for the 2nd after 1st fails");
		}
	}

	void TestPersistenceFailurePreservesAck(Gateway &gateway, const std::string &dbPath) {
		const std::string serial = "020000000103";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		Poco::Data::Session sess("SQLite", dbPath);
		sess << "CREATE TRIGGER fail_cmd_insert BEFORE INSERT ON CommandList "
				"BEGIN SELECT RAISE(ABORT, 'simulated addcommand failure'); END;",
			Poco::Data::Keywords::now;
		struct TriggerCleanup {
			Poco::Data::Session &Sess;
			~TriggerCleanup() {
				try {
					Sess << "DROP TRIGGER IF EXISTS fail_cmd_insert;", Poco::Data::Keywords::now;
				} catch (...) {
				}
			}
		} cleanup{sess};

		const auto response = Upgrade(serial, OnlineOnly);
		const auto frame = connection->WaitForFrame();
		Check(response.status == OK, "device acknowledgement must not become HTTP 500 on AddCommand failure");
		Check(response.body->getValue<std::string>("status") == "completed" &&
				  response.body->getValue<std::uint64_t>("errorCode") == 0 &&
				  !response.body->getValue<std::string>("UUID").empty() &&
				  response.body->getValue<std::uint64_t>("executed") >= frame.sent,
			  "HTTP response must preserve the actual device acknowledgement");
		Check(CommandHistory(serial).empty(), "simulated storage failure must leave command history empty");

		const std::string rejectedSerial = "020000000104";
		CreateDevice(rejectedSerial);
		auto rejectedConn = gateway.Connect(
			rejectedSerial, Send::Confirm, R"({"result":{"status":{"error":7,"text":"bad image"}}})");
		const auto rejectedResp = Upgrade(rejectedSerial, OnlineOnly);
		const auto rejectedFrame = rejectedConn->WaitForFrame();
		Check(rejectedResp.status == BadRequest &&
				  rejectedResp.body->getValue<std::string>("status") == "failed" &&
				  rejectedResp.body->getValue<std::uint64_t>("errorCode") == 7 &&
				  rejectedResp.body->getValue<std::string>("errorText") == "bad image" &&
				  !rejectedResp.body->getValue<std::string>("UUID").empty() &&
				  rejectedResp.body->getValue<std::uint64_t>("executed") >= rejectedFrame.sent,
			  "device rejection must preserve HTTP 400 and error payload on AddCommand failure");

		const std::string timedOutSerial = "020000000105";
		CreateDevice(timedOutSerial);
		auto timedOutConn = gateway.Connect(timedOutSerial, Send::Confirm, "");
		const auto timedOutResp = Upgrade(timedOutSerial, OnlineOnly);
		const auto timedOutFrame = timedOutConn->WaitForFrame();
		Check(timedOutResp.status == OK &&
				  timedOutResp.body->getValue<std::string>("status") == "timedout" &&
				  timedOutResp.body->getValue<std::uint64_t>("errorCode") == 0 &&
				  !timedOutResp.body->getValue<std::string>("UUID").empty() &&
				  timedOutResp.body->getValue<std::uint64_t>("executed") >= timedOutFrame.sent,
			  "acknowledgement timeout must preserve HTTP 200 timedout payload on AddCommand failure");

		const std::string legacySerial = "020000000106";
		CreateDevice(legacySerial);
		const std::string legacyBody =
			R"({"serialNumber":")" + legacySerial + R"(","uri":"https://example.test/firmware.bin"})";
		Test::MockHTTPServerResponse legacyRawResp;
		Test::MockHTTPServerRequest legacyRawReq(legacyRawResp, legacyBody);
		legacyRawReq.setMethod(Poco::Net::HTTPRequest::HTTP_POST);
		legacyRawReq.setURI("/api/v1/device/" + legacySerial + "/upgrade");
		legacyRawReq.setContentType("application/json");
		legacyRawReq.setContentLength(legacyBody.size());
		legacyRawReq.set("X-API-KEY", Daemon()->Hash());
		legacyRawReq.set("X-INTERNAL-NAME", "mango-fms");
		RESTAPIHandler::BindingMap legacyBindings;
		Check(RESTAPIHandler::ParseBindings(
				  Poco::URI(legacyRawReq.getURI()).getPath(), RESTAPI_device_commandHandler::PathName(), legacyBindings),
			  "legacy request must match device command route");
		RESTAPI_GenericServerAccounting legacyAccounting;
		RESTAPI_device_commandHandler legacyHandler(legacyBindings, Poco::Logger::root(), legacyAccounting, 1, true);
		struct LegacyRunner : Poco::Runnable {
			RESTAPI_device_commandHandler &H;
			Test::MockHTTPServerRequest &Req;
			Test::MockHTTPServerResponse &Res;
			LegacyRunner(RESTAPI_device_commandHandler &h, Test::MockHTTPServerRequest &q, Test::MockHTTPServerResponse &s)
				: H(h), Req(q), Res(s) {}
			void run() override { H.handleRequest(Req, Res); }
		} legacyRunner(legacyHandler, legacyRawReq, legacyRawResp);
		Poco::Thread legacyThread("test-legacy-500");
		legacyThread.start(legacyRunner);
		legacyThread.join();
		Check(legacyRawResp.getStatus() == Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR,
			  "legacy command persistence failure must still return HTTP 500");
	}

	void InitializeGateway(const std::string &config) {
		auto app = Daemon();
		app->handleConfig("file", config);
		app->StartEverything(*app);
	}

} // namespace

int main(int argc, char **argv) {
	try {
		if (argc == 5 && std::string(argv[1]) == "--check-retry-after-restart") {
			InitializeGateway(argv[2]);
			Gateway gateway;
			auto connection = gateway.Connect(argv[3]);
			ExpectLegacyUpgradesBlocked(argv[3], argv[4]);
			const auto busy = ExpectGatewayError(Upgrade(argv[3], OnlineOnly), 1145);
			Check(busy.find(argv[4]) != std::string::npos && connection->FrameCount() == 0,
				  "the retry must block new upgrades in a fresh process");
			return 0;
		}

		if (argc == 6 && std::string(argv[1]) == "--check-scheduled-upgrade-after-restart") {
			InitializeGateway(argv[2]);
			Gateway gateway;
			ExpectUnresolvedScheduledUpgrade(gateway, argv[3], argv[4], std::stoull(argv[5]));
			return 0;
		}

		if (argc == 4 && std::string(argv[1]) == "--check-expired-configure") {
			InitializeGateway(argv[2]);
			Gateway gateway;
			const std::string serial = argv[3];
			const auto committed = DeviceRecord(serial);
			auto connection = gateway.Connect(serial, Send::Confirm, "", committed.UUID - 1);
			ExpectCommittedConfiguration(connection->WaitForFrame(), committed);
			Check(connection->FrameCount() == 1, "recovery after restart must send one frame");
			return 0;
		}

		if (argc == 5 && std::string(argv[1]) == "--check-bulk-delete-rollback") {
			InitializeGateway(argv[2]);
			Gateway gateway;
			const std::string serial = argv[3];
			const std::string uuid = argv[4];
			const auto pending = DeviceRecord(serial);
			Check(pending.pendingConfigurationCmd == uuid && CommandRecord(uuid).Status == "pending",
				  "rollback must preserve the pending owner and command across restart");
			auto connection = gateway.Connect(serial, Send::Confirm, "", pending.UUID - 1);
			Check(connection->FrameCount() == 0, "the preserved schedule must still protect its pending configuration");
			Check(BulkDeleteCommands(serial) == OK, "bulk deletion must succeed after the injected failure is removed");
			return 0;
		}

		Poco::TemporaryFile directory;
		std::filesystem::create_directories(directory.path());
		const auto config = directory.path() + "/test.properties";
		{
			std::ofstream properties(config);
			properties << "openwifi.system.data=" << directory.path() << '\n'
					   << "openwifi.system.uri.private=http://localhost\n"
					   << "openwifi.system.uri.public=http://localhost\n"
					   << "openwifi.system.uri.ui=http://localhost\n"
					   << "storage.type=sqlite\n"
					   << "storage.type.sqlite.db=test.db\n"
					   << "upgrade.onlineonly.timeout=1\n"
					   << "logging.type=null\n"
					   << "logging.websocket=true\n";
			std::ofstream registry(directory.path() + "/registry.json");
			registry << R"({"script_db_initialized":true})";
		}
		InitializeGateway(config);
		Gateway gateway;

		const auto dbPath = directory.path() + "/test.db";
		TestInvalidScheduledUpgrades(gateway, dbPath);
		TestInvalidUpgradeRace(gateway, dbPath);
		TestUpgradeTransportException(gateway);
		TestScheduledUpgradeSurvivesReconnectAndRestart(gateway, argv[0], config, dbPath);
		TestUpgradeCancellationBeforeClaim(gateway);
		TestUpgradeReplacementBeforeReservation(gateway);
		TestUpgradeDeletionDuringDispatch(gateway);
		TestUpgradeRetryPreservesProtection(gateway, dbPath, argv[0], config);
		TestUnsentUpgradeCannotHideAttempt(gateway);
		TestUpgradeLookupFailure(gateway, dbPath);
		TestDirectUpgradeSendFailurePreservesProtection(gateway);
		TestDeviceDeletionPreservesUpgrade(gateway);
		TestSchedulerOverlap(gateway);
		TestBulkCancelledConfigureReconciliation(gateway);
		TestBulkDeletePreservesNewerConfigure(gateway);
		TestCancelAfterSchedulerSelection(gateway, true);
		TestBulkDeleteAfterConfigureClaim(gateway);
		TestBulkDeleteRollbackAfterRestart(argv[0], config, dbPath);
		TestCancelledConfigureReconciliation(gateway);
		TestCancelAfterSchedulerSelection(gateway);
		TestConfigureQueueFailureAndNewerOwner(gateway, dbPath);
		TestExpiredConfigureAfterRestart(argv[0], config, dbPath);
		TestUncertainConfigureRecovery(gateway, dbPath);
		TestAutomaticConfigureDeferral(gateway);
		TestAutomaticConfigureAdmission(gateway);
		TestAutomaticConfigureFailureReleasesReservation(gateway, dbPath);
		TestAutomaticConfigurePreservesExplicitPendingState(gateway);
		TestAutomaticConfigureReadsAfterReservation(gateway);
		TestAutomaticConfigureFreshMatchOrMissingDevice(gateway, dbPath);
		TestRESTConfigureAdmission(gateway);
		TestScheduledConfigureAdmission(gateway);
		TestOfflineAndLegacyQueue();
		TestPendingUpgradeTakesPriority(gateway);
		TestSentLegacyUpgradeBlocksUntilExpiry(gateway);
		TestInvalidOptions(gateway);
		TestKafkaRejection(gateway);
		TestSignatureRequirement(gateway);
		TestDisconnectDuringSend(gateway);
		TestAcknowledgementBeforeSendFailure(gateway);
		TestBusyWithAnotherCommand(gateway);
		TestRejectedAndInvalidReplies(gateway);
		TestUnsignedUpgradeErrorCode(gateway);
		TestAcknowledgementPreservesHistory(gateway);
		TestOverlappingRequests(gateway);
		TestAcknowledgementTimeout(gateway);
		TestPersistenceFailurePreservesAck(gateway, dbPath);
		TestMduConfigureLifecycle(gateway);
	} catch (const Poco::Exception &e) {
		std::cerr << e.displayText() << '\n';
		return 1;
	} catch (const std::exception &e) {
		std::cerr << e.what() << '\n';
		return 1;
	}
}
