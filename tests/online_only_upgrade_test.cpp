/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2026 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */

#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>

#include "Poco/JSON/Parser.h"
#include "Poco/TemporaryFile.h"

#include "AP_ServerProvider.h"
#include "CommandManager.h"
#include "Daemon.h"
#include "RESTAPI/RESTAPI_device_commandHandler.h"
#include "StorageService.h"
#include "mock_http.h"

using namespace OpenWifi;

namespace {

	const std::string Serial = "000000000089";

	void Check(bool condition, const std::string &message) {
		if (!condition) {
			throw std::runtime_error(message);
		}
	}

	class TestConnection : public AP_Connection {
	  public:
		TestConnection()
			: AP_Connection(Poco::Logger::root(), nullptr, 89) {
			State_.Connected = true;
		}

		void Start() override {}
		void EndConnection() override {}
		bool ValidatedDevice() override { return true; }
		void ProcessIncomingFrame() override {}

		bool Send(const std::string &payload, std::chrono::milliseconds) override {
			sent = Utils::Now();
			frames.push_back(payload);
			return true;
		}

		std::uint64_t sent = 0;
		std::vector<std::string> frames;
	};

	struct HttpResponse {
		Poco::Net::HTTPResponse::HTTPStatus status;
		Poco::JSON::Object::Ptr body;
	};

	HttpResponse Upgrade(const std::string &options) {
		const auto body = R"({"serialNumber":")" + Serial +
						  R"(","uri":"https://example.test/firmware.bin")" + options + "}";
		Test::MockHTTPServerResponse response;
		Test::MockHTTPServerRequest request(response, body);
		request.setMethod(Poco::Net::HTTPRequest::HTTP_POST);
		request.setURI("/api/v1/device/" + Serial + "/upgrade");
		request.setContentType("application/json");
		request.setContentLength(body.size());
		request.set("X-API-KEY", Daemon()->Hash());
		request.set("X-INTERNAL-NAME", "mango-fms");

		RESTAPIHandler::BindingMap bindings;
		Check(RESTAPIHandler::ParseBindings(request.getURI(), RESTAPI_device_commandHandler::PathName(), bindings),
			  "request must match the device command route");
		RESTAPI_GenericServerAccounting accounting;
		RESTAPI_device_commandHandler handler(bindings, Poco::Logger::root(), accounting, 1, true);
		handler.handleRequest(request, response);

		Poco::JSON::Parser parser;
		return {response.getStatus(), parser.parse(response.Body()).extract<Poco::JSON::Object::Ptr>()};
	}

	std::vector<GWObjects::CommandDetails> CommandHistory() {
		auto serial = Serial;
		std::vector<GWObjects::CommandDetails> commands;
		Check(StorageService()->GetCommands(serial, 0, 0, 0, 100, commands),
			  "could not read command history");
		return commands;
	}

	void TestOfflineUpgrade() {
		auto response = Upgrade(R"(,"onlineOnly":true)");
		Check(response.status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
			  "online-only upgrade for an offline device must return HTTP 400");
		Check(response.body->getValue<int>("ErrorCode") == 400 &&
				  response.body->getValue<std::string>("ErrorDescription").starts_with("1033:"),
			  "offline error must identify DeviceNotConnected");
		Check(CommandHistory().empty(), "offline upgrade must leave command history empty");
	}

	void TestAcknowledgementTimeout() {
		auto connection = std::make_shared<TestConnection>();
		auto server = GetAPServer();
		auto serial = Utils::SerialNumberToInt(Serial);
		server->AddConnection(connection);
		server->StartSession(89, serial);

		auto response = Upgrade(R"(,"onlineOnly":true,"when":0)");
		Check(response.status == Poco::Net::HTTPResponse::HTTP_OK,
			  "confirmed send without a reply must return HTTP 200");
		Check(response.body->getValue<std::string>("status") == "timedout" &&
				  response.body->getValue<int>("errorCode") == 0,
			  "timeout must be distinct from a device failure");
		Check(connection->frames.size() == 1, "the device must receive exactly one command");
		Poco::JSON::Parser parser;
		auto frame = parser.parse(connection->frames.front()).extract<Poco::JSON::Object::Ptr>();
		Check(frame->getValue<std::string>("method") == "upgrade", "device must receive an upgrade");

		const auto uuid = response.body->getValue<std::string>("UUID");
		const auto executed = response.body->getValue<std::uint64_t>("executed");
		Check(!uuid.empty() && executed >= connection->sent && executed <= connection->sent + 1,
			  "response must identify the command and the confirmed send time");
		const auto history = CommandHistory();
		Check(history.size() == 1 && history.front().UUID == uuid &&
				  history.front().Status == "timedout" && history.front().Executed == executed &&
				  history.front().ErrorCode == 0 && history.front().Completed >= executed,
			  "only the terminal timeout must be recorded");
		server->EndSession(89, serial);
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
					   << "logging.type=null\n"
					   << "logging.websocket=true\n";
			std::ofstream registry(directory.path() + "/registry.json");
			registry << R"({"script_db_initialized":true})";
		}
		auto app = Daemon();
		app->handleConfig("file", config);
		app->StartEverything(*app);

		Check(StorageService()->Start() == 0, "could not start SQLite storage");
		GWObjects::Device device;
		device.SerialNumber = Serial;
		device.Configuration = R"({"uuid":1})";
		Check(StorageService()->CreateDevice(device), "could not create test device");

		TestOfflineUpgrade();
		TestAcknowledgementTimeout();

		StorageService()->Stop();
	} catch (const Poco::Exception &e) {
		std::cerr << e.displayText() << '\n';
		return 1;
	} catch (const std::exception &e) {
		std::cerr << e.what() << '\n';
		return 1;
	}
}
