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
#include "Poco/TemporaryFile.h"
#include "Poco/Thread.h"
#include "Poco/URI.h"

#include "AP_KAFKA_Server.h"
#include "AP_ServerProvider.h"
#include "CommandManager.h"
#include "Daemon.h"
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

	class TestConnection : public AP_Connection {
	  public:
		enum class FirstSend { Confirm, Hold, Disconnect, ReplyBeforeSendFailure };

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
			if (first && Action_ == FirstSend::Disconnect) {
				Disconnect();
				return false;
			}
			if (first && Action_ == FirstSend::Hold && !Release_.tryWait(5000)) {
				return false;
			}
			const auto &reply = first ? Reply_ : Ack;
			if (!reply.empty()) {
				Respond(frame, reply);
			}
			return !first || Action_ != FirstSend::ReplyBeforeSendFailure;
		}

		void Respond(const Frame &frame, const std::string &payload = Ack) {
			auto reply = Parse(payload);
			reply->set("jsonrpc", "2.0");
			reply->set("id", frame.payload->getValue<std::uint64_t>("id"));
			std::ostringstream framePayload;
			reply->stringify(framePayload);
			ProcessWebSocketPayload(framePayload.str());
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
			Logger_.setLevel(Poco::Message::PRIO_DEBUG);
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
		}

		std::shared_ptr<TestConnection> Connect(const std::string &serial, Send action = Send::Confirm,
												const std::string &reply = Ack) {
			auto &server = *GetAPServer();
			const auto id = Utils::SerialNumberToInt(serial);
			auto connection = std::make_shared<TestConnection>(serial, server, action, reply);
			Connections_.push_back(connection);
			server.AddConnection(connection);
			server.StartSession(id, id);
			return connection;
		}

		~Gateway() {
			CommandManager()->Stop();
			for (const auto &connection : Connections_) {
				connection->Disconnect();
			}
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

		const auto runScheduler = [] {
			Worker scheduler([] {
				Poco::Timer timer;
				CommandManager()->onCommandRunnerTimer(timer);
			});
			scheduler.Finish();
		};
		runScheduler();
		const auto busy = ExpectGatewayError(Upgrade(serial, OnlineOnly), 1145);
		const auto beforeExpiry = CommandRecord(legacy.UUID);
		Check(busy.find(legacy.UUID) != std::string::npos && beforeExpiry.Status == "pending" &&
				  beforeExpiry.Executed == legacy.Executed && connection->FrameCount() == 0,
			  "sent legacy upgrade must block online-only admission without being sent again");

		legacy.Submitted -= CommandManager()->CommandTimeout() + 1;
		legacy.Executed = legacy.Submitted;
		Check(StorageService()->AddCommand(legacy.SerialNumber, legacy, pending),
			  "could not age the sent legacy upgrade past command.timeout");
		runScheduler();
		Check(CommandRecord(legacy.UUID).Status == "timedout" && connection->FrameCount() == 0,
			  "scheduler must time out the legacy record without resending it");

		const auto upgrade = Upgrade(serial, OnlineOnly);
		ExpectUpgradeResult(upgrade, connection->WaitForFrame(), "completed");
		Check(connection->FrameCount() == 1 && CommandHistory(serial).size() == 2,
			  "online-only upgrade must be admitted after expiry and keep both history entries");
	}

	void TestInvalidOptions(Gateway &gateway) {
		const std::string serial = "020000000091";
		CreateDevice(serial);
		auto connection = gateway.Connect(serial);
		for (const auto *options : {R"(,"onlineOnly":"true")", R"(,"onlineOnly":1)",
									R"(,"onlineOnly":null)", R"(,"onlineOnly":true,"when":1)"}) {
			ExpectGatewayError(Upgrade(serial, options), 1018);
		}
		Check(connection->FrameCount() == 0 && CommandHistory(serial).empty(),
			  "invalid online-only requests must send no frame and leave no record");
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
		connection->Respond(frame);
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
		// An executed upgrade is still in history and is ineligible for scheduling.
		legacy.UUID = "556d551c-1bf0-4b61-a854-7d2ac07f0089";
		legacy.SerialNumber = serial;
		legacy.Command = "upgrade";
		Check(StorageService()->AddCommand(legacy.SerialNumber, legacy,
										   Storage::CommandExecutionType::COMMAND_EXECUTED),
			  "could not seed an executed legacy upgrade");

		const auto response = Upgrade(serial, OnlineOnly + When(0));
		ExpectUpgradeResult(response, connection->WaitForFrame(), "completed");
		const auto prior = CommandRecord(legacy.UUID);
		Check(prior.Status == "executed" && prior.Executed == legacy.Executed && prior.Completed == 0 &&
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

} // namespace

int main() {
	try {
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
		auto app = Daemon();
		app->handleConfig("file", config);
		app->StartEverything(*app);

		Gateway gateway;
		const auto deadline = std::chrono::steady_clock::now() + 5s;
		while (!CommandManager()->Running()) {
			Check(std::chrono::steady_clock::now() < deadline, "command manager did not start");
			Poco::Thread::sleep(10);
		}

		TestSchedulerOverlap(gateway);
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
		TestPersistenceFailurePreservesAck(gateway, directory.path() + "/test.db");
	} catch (const Poco::Exception &e) {
		std::cerr << e.displayText() << '\n';
		return 1;
	} catch (const std::exception &e) {
		std::cerr << e.what() << '\n';
		return 1;
	}
}
