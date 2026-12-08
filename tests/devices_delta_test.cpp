/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */

#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "Poco/Data/SQLite/Connector.h"
#include "Poco/Data/Session.h"
#include "Poco/Data/Statement.h"
#include "Poco/JSON/Array.h"
#include "Poco/JSON/Object.h"
#include "Poco/JSON/Parser.h"
#include "Poco/Logger.h"
#include "Poco/TemporaryFile.h"
#include "Poco/Net/HTTPServerParams.h"
#include "Poco/Net/HTTPServerRequest.h"
#include "Poco/Net/HTTPServerResponse.h"
#include "Poco/Net/SocketAddress.h"
#include "Poco/Tuple.h"
#include "Poco/Util/Application.h"

#include "AP_Connection.h"
#include "AP_ServerProvider.h"
#include "CentralConfig.h"
#include "Daemon.h"
#include "FindCountry.h"
#include "OUIServer.h"
#include "RADIUSSessionTracker.h"
#include "RESTAPI/RESTAPI_devices_handler.h"
#include "RESTObjects/RESTAPI_GWobjects.h"
#include "SDKcalls.h"
#include "SerialNumberCache.h"
#include "StateUtils.h"
#include "StorageService.h"
#include "framework/AuthClient.h"
#include "framework/KafkaManager.h"
#include "framework/MicroServiceFuncs.h"
#include "framework/RESTAPI_GenericServerAccounting.h"

namespace OpenWifi {

	namespace {
		std::string g_test_data_dir;
		std::string g_test_db_name = "test_owgw.db";
	} // namespace

	std::string MicroServiceConfigGetString(const std::string &key, const std::string &fallback) {
		if (key == "storage.type")
			return "sqlite";
		if (key == "storage.type.sqlite.db")
			return g_test_db_name;
		return fallback;
	}

	bool MicroServiceConfigGetBool(const std::string &, bool fallback) { return fallback; }
	std::uint64_t MicroServiceConfigGetInt(const std::string &, std::uint64_t fallback) {
		return fallback;
	}
	const std::string &MicroServiceDataDirectory() { return g_test_data_dir; }
	std::string MicroServiceConfigPath(const std::string &, const std::string &fallback) {
		return fallback;
	}
	std::string MicroServiceCreateUUID() { return "00000000-0000-4000-8000-000000000001"; }
	bool AllowExternalMicroServices() { return true; }
	bool MicroServiceIsValidAPIKEY(const Poco::Net::HTTPServerRequest &) { return true; }

	bool AuthClient::IsAuthorized(const std::string &, SecurityObjects::UserInfoAndPolicy &,
								  std::uint64_t, bool &Expired, bool &Contacted, bool) {
		Expired = false;
		Contacted = true;
		return false;
	}

	bool AuthClient::IsValidApiKey(const std::string &, SecurityObjects::UserInfoAndPolicy &,
								   std::uint64_t, bool &Expired, bool &Contacted,
								   bool &Suspended) {
		Expired = false;
		Contacted = true;
		Suspended = false;
		return false;
	}

	// Minimal stubs for external/non-storage subsystems referenced by linked translation units
	namespace Config {
		Config::Config() = default;
		bool Config::SetUUID(uint64_t) { return true; }
		bool Config::Valid() { return true; }
		std::string Config::Default() { return "{}"; }
		Poco::JSON::Object::Ptr Config::to_json() { return new Poco::JSON::Object; }
		std::uint64_t Config::UUID() { return 1; }

		Capabilities::Capabilities(const Poco::JSON::Object::Ptr &) {}
		const std::string &Capabilities::Compatible() const {
			static const std::string kEmpty;
			return kEmpty;
		}
		const std::string &Capabilities::Model() const {
			static const std::string kEmpty;
			return kEmpty;
		}
		const std::string &Capabilities::Platform() const {
			static const std::string kEmpty;
			return kEmpty;
		}
		const std::string &Capabilities::AsString() const {
			static const std::string kEmpty = "{}";
			return kEmpty;
		}
	} // namespace Config

	bool SDKCalls::GetProvisioningConfiguration(const std::string &, std::string &) {
		return false;
	}

	int SerialNumberCache::Start() { return 0; }
	void SerialNumberCache::Stop() {}
	void SerialNumberCache::AddSerialNumber(const std::string &) {}
	void SerialNumberCache::DeleteSerialNumber(const std::string &) {}

	int OUIServer::Start() { return 0; }
	void OUIServer::Stop() {}
	void OUIServer::reinitialize(Poco::Util::Application &) {}
	std::string OUIServer::GetManufacturer(const std::string &) { return ""; }

	void KafkaProducer::run() {}
	void KafkaProducer::Start() {}
	void KafkaProducer::Stop() {}
	void KafkaConsumer::run() {}
	void KafkaConsumer::Start() {}
	void KafkaConsumer::Stop() {}
	void KafkaManager::initialize(Poco::Util::Application &) {}
	int KafkaManager::Start() { return 0; }
	void KafkaManager::Stop() {}
	void KafkaManager::PostMessage(const char *, const std::string &,
								   const Poco::JSON::Object &, bool) {}

	int RADIUSSessionTracker::Start() { return 0; }
	void RADIUSSessionTracker::Stop() {}
	void RADIUSSessionTracker::run() {}

	bool Storage::FindDefaultConfigurationForModel(const std::string &, const std::string &,
												   GWObjects::DefaultConfiguration &) {
		return false;
	}
	bool Storage::CreateDeviceCapabilities(Poco::Data::Session &, std::string &,
										   const Config::Capabilities &) {
		return true;
	}

	namespace StateUtils {
		bool ComputeAssociations(const Poco::JSON::Object::Ptr, uint64_t &, uint64_t &,
								 uint64_t &, uint64_t &) {
			return false;
		}
	} // namespace StateUtils

	AP_Connection::AP_Connection(Poco::Logger &logger, std::shared_ptr<LockedDbSession> session,
								 uint64_t connectionID)
		: Logger_(logger), DbSession_(std::move(session)) {
		State_.sessionId = connectionID;
	}

	AP_Server::AP_Server(const std::string &Name, const std::string &ShortName,
						 const std::string &SubSystem)
		: SubSystemServer(Name, ShortName, SubSystem) {}
	AP_Server::~AP_Server() = default;
	void AP_Server::run() {}
	bool AP_Server::GetHealthDevices(std::uint64_t, std::uint64_t, std::vector<std::string> &) {
		return true;
	}
	bool AP_Server::GetStatistics(uint64_t, std::string &) const { return false; }
	namespace {
		AP_Connection *testConnection = nullptr;
	}

	bool AP_Server::GetState(uint64_t, GWObjects::ConnectionState &state) const {
		return testConnection && testConnection->GetState(state);
	}
	bool AP_Server::GetHealthcheck(uint64_t, GWObjects::HealthCheck &) const { return false; }

	namespace {
		class StubAPServer : public AP_Server {
		  public:
			StubAPServer()
				: AP_Server("AP_Server", "AP-SVR", "ap") {
			}
			int Start() override { return 0; }
			void Stop() override {}
			bool ValidateCertificate(const std::string &,
									 const Poco::Crypto::X509Certificate &) override {
				return true;
			}
		};
	} // namespace

	AP_Server *AP_ServerProvider::Get() {
		static StubAPServer stub;
		return &stub;
	}
	void AP_ServerProvider::Register(AP_Server *) {}

} // namespace OpenWifi

using namespace OpenWifi;

namespace {

	void Check(bool condition, const std::string &message) {
		if (!condition) {
			std::cerr << "TEST FAILURE: " << message << '\n';
			std::exit(EXIT_FAILURE);
		}
	}

	class MockHTTPServerResponse : public Poco::Net::HTTPServerResponse {
	  public:
		void sendContinue() override {}
		std::ostream &send() override {
			sent_ = true;
			return body_;
		}
		void sendFile(const std::string &, const std::string &) override { sent_ = true; }
		void sendBuffer(const void *pBuffer, std::size_t length) override {
			sent_ = true;
			body_.write(static_cast<const char *>(pBuffer), static_cast<std::streamsize>(length));
		}
		void redirect(const std::string &, HTTPStatus status) override {
			setStatus(status);
			sent_ = true;
		}
		void requireAuthentication(const std::string &) override {
			setStatus(HTTP_UNAUTHORIZED);
			sent_ = true;
		}
		bool sent() const override { return sent_; }

		std::string Body() const { return body_.str(); }

	  private:
		bool sent_ = false;
		std::ostringstream body_;
	};

	class MockHTTPServerRequest : public Poco::Net::HTTPServerRequest {
	  public:
		explicit MockHTTPServerRequest(Poco::Net::HTTPServerResponse &resp)
			: response_(resp), params_(new Poco::Net::HTTPServerParams) {}

		std::istream &stream() override { return emptyBody_; }
		const Poco::Net::SocketAddress &clientAddress() const override { return clientAddr_; }
		const Poco::Net::SocketAddress &serverAddress() const override { return serverAddr_; }
		const Poco::Net::HTTPServerParams &serverParams() const override { return *params_; }
		Poco::Net::HTTPServerResponse &response() const override { return response_; }
		bool secure() const override { return true; }

	  private:
		Poco::Net::HTTPServerResponse &response_;
		Poco::AutoPtr<Poco::Net::HTTPServerParams> params_;
		Poco::Net::SocketAddress clientAddr_{"127.0.0.1", 12345};
		Poco::Net::SocketAddress serverAddr_{"127.0.0.1", 17002};
		std::istringstream emptyBody_;
	};

	struct HttpResponseResult {
		Poco::Net::HTTPResponse::HTTPStatus status;
		Poco::JSON::Object::Ptr body;
	};

	HttpResponseResult SendDevicesGet(const std::string &uri) {
		MockHTTPServerResponse resp;
		MockHTTPServerRequest req(resp);
		req.setMethod(Poco::Net::HTTPRequest::HTTP_GET);
		req.setURI(uri);
		req.set("X-API-KEY", "test-key");
		req.set("X-INTERNAL-NAME", "mango-fms");

		RESTAPIHandler::BindingMap bindings;
		RESTAPI_GenericServerAccounting serverAccounting;
		RESTAPI_devices_handler handler(bindings, Poco::Logger::root(), serverAccounting, 1, true);
		handler.handleRequest(req, resp);

		Poco::JSON::Parser parser;
		auto parsed = parser.parse(resp.Body()).extract<Poco::JSON::Object::Ptr>();
		return HttpResponseResult{resp.getStatus(), parsed};
	}

	void ResetDeviceTables() {
		Poco::Data::Session sess = StorageService()->Pool().get();
		sess << "DELETE FROM Devices", Poco::Data::Keywords::now;
		sess << "DELETE FROM BlackList", Poco::Data::Keywords::now;
	}

	void CreateLegacyDevicesTable() {
		Poco::Data::SQLite::Connector::registerConnector();
		Poco::Data::Session sess("SQLite", g_test_data_dir + "/" + g_test_db_name);
		sess << "CREATE TABLE Devices ("
				"SerialNumber VARCHAR(30) PRIMARY KEY, DeviceType VARCHAR(32), MACAddress VARCHAR(30), "
				"Manufacturer VARCHAR(64), Configuration TEXT, Notes TEXT, Owner VARCHAR(64), "
				"Location TEXT, Venue VARCHAR(64), DevicePassword VARCHAR(64), Firmware VARCHAR(128), "
				"Compatible VARCHAR(128), FWUpdatePolicy VARCHAR(128), UUID BIGINT, "
				"CreationTimestamp BIGINT, LastConfigurationChange BIGINT, "
				"LastConfigurationDownload BIGINT, LastFWUpdate BIGINT)",
			Poco::Data::Keywords::now;
	}

	void InsertDeviceRow(const std::string &serial, const std::string &deviceType,
						 uint64_t modified, const std::string &entity = "",
						 const std::string &venue = "", bool setModifiedNull = false) {
		Poco::Data::Session sess = StorageService()->Pool().get();
		std::string s = serial;
		std::string dt = deviceType;
		std::string ent = entity;
		std::string ven = venue;
		if (setModifiedNull) {
			sess << "INSERT INTO Devices (SerialNumber, DeviceType, MACAddress, Manufacturer, "
					"Configuration, Notes, Owner, Location, Firmware, Compatible, FWUpdatePolicy, "
					"UUID, CreationTimestamp, LastConfigurationChange, LastConfigurationDownload, "
					"LastFWUpdate, Venue, DevicePassword, subscriber, entity, modified, locale, "
					"restrictedDevice, pendingConfiguration, pendingConfigurationCmd, "
					"restrictionDetails, pendingUUID, simulated, lastRecordedContact, "
					"certificateExpiryDate, connectReason, groupId, ipAddress) "
					"VALUES (?, ?, '', '', '{}', '[]', '', '', 'fw-1', 'model-a', '', 1, 1, 1, 1, "
					"1, ?, '', '', ?, NULL, '', 0, '', '', '{}', 0, 0, 0, 0, '', 0, '')",
				Poco::Data::Keywords::use(s), Poco::Data::Keywords::use(dt),
				Poco::Data::Keywords::use(ven), Poco::Data::Keywords::use(ent),
				Poco::Data::Keywords::now;
		} else {
			uint64_t mod = modified;
			sess << "INSERT INTO Devices (SerialNumber, DeviceType, MACAddress, Manufacturer, "
					"Configuration, Notes, Owner, Location, Firmware, Compatible, FWUpdatePolicy, "
					"UUID, CreationTimestamp, LastConfigurationChange, LastConfigurationDownload, "
					"LastFWUpdate, Venue, DevicePassword, subscriber, entity, modified, locale, "
					"restrictedDevice, pendingConfiguration, pendingConfigurationCmd, "
					"restrictionDetails, pendingUUID, simulated, lastRecordedContact, "
					"certificateExpiryDate, connectReason, groupId, ipAddress) "
					"VALUES (?, ?, '', '', '{}', '[]', '', '', 'fw-1', 'model-a', '', 1, 1, 1, 1, "
					"1, ?, '', '', ?, ?, '', 0, '', '', '{}', 0, 0, 0, 0, '', 0, '')",
				Poco::Data::Keywords::use(s), Poco::Data::Keywords::use(dt),
				Poco::Data::Keywords::use(ven), Poco::Data::Keywords::use(ent),
				Poco::Data::Keywords::use(mod), Poco::Data::Keywords::now;
		}
	}

	std::vector<std::string> ExtractSerials(const Poco::JSON::Array::Ptr &arr) {
		std::vector<std::string> out;
		for (std::size_t i = 0; i < arr->size(); ++i) {
			auto item = arr->getObject(static_cast<unsigned int>(i));
			out.push_back(item->getValue<std::string>("serialNumber"));
		}
		return out;
	}

	void TestCompositeModifiedSerialIndex() {
		Poco::Data::Session sess = StorageService()->Pool().get();
		std::vector<Poco::Tuple<int, int, std::string>> rows;
		sess << "PRAGMA index_info('DeviceModifiedSerial')",
			Poco::Data::Keywords::into(rows), Poco::Data::Keywords::now;
		Check(rows.size() == 2, "DeviceModifiedSerial index must exist with 2 columns");
		Check(rows[0].get<2>() == "modified",
			  "DeviceModifiedSerial first column must be modified");
		Check(rows[1].get<2>() == "SerialNumber",
			  "DeviceModifiedSerial second column must be SerialNumber");
	}

	void TestAfterKeysetPaginationAndBlacklist() {
		ResetDeviceTables();
		InsertDeviceRow("000000000001", "ap", 100);
		InsertDeviceRow("000000000002", "switch", 200);
		InsertDeviceRow("00000000000a", "olg", 300);
		InsertDeviceRow("00000000000b", "ap", 400);

		GWObjects::BlackListedDevice bl;
		bl.serialNumber = "000000000002";
		bl.author = "admin";
		bl.reason = "test";
		bl.created = 200;
		Check(StorageService()->AddBlackListDevice(bl), "blacklist insert must succeed");

		auto page1 = SendDevicesGet("/api/v1/devices?limit=2");
		Check(page1.status == Poco::Net::HTTPResponse::HTTP_OK, "page1 must return 200");
		auto arr1 = page1.body->getArray("devices");
		auto s1 = ExtractSerials(arr1);
		Check((s1 == std::vector<std::string>{"000000000001", "000000000002"}),
			  "page1 must return first two devices in serialNumber ASC order");
		Check(arr1->getObject(1)->getValue<std::string>("deviceType") == "switch",
			  "page1 deviceType must match row");
		Check(arr1->getObject(1)->getValue<bool>("blackListed") == true,
			  "page1 blackListed must reflect BlackList cache");
		Check(arr1->getObject(0)->getValue<bool>("blackListed") == false,
			  "non-blacklisted device must have blackListed=false");

		auto page2 = SendDevicesGet("/api/v1/devices?after=000000000002&limit=2");
		Check(page2.status == Poco::Net::HTTPResponse::HTTP_OK, "page2 must return 200");
		auto s2 = ExtractSerials(page2.body->getArray("devices"));
		Check((s2 == std::vector<std::string>{"00000000000a", "00000000000b"}),
			  "after=000000000002 must return next two devices");

		auto upperAfter = SendDevicesGet("/api/v1/devices?after=00000000000A&limit=2");
		Check(upperAfter.status == Poco::Net::HTTPResponse::HTTP_OK,
			  "uppercase after must return 200");
		auto sUpper = ExtractSerials(upperAfter.body->getArray("devices"));
		Check((sUpper == std::vector<std::string>{"00000000000b"}),
			  "uppercase after must be lowercased for keyset comparison");

		auto page3 = SendDevicesGet("/api/v1/devices?after=00000000000b&limit=2");
		Check(page3.status == Poco::Net::HTTPResponse::HTTP_OK, "page3 must return 200");
		Check(page3.body->getArray("devices")->size() == 0,
			  "after last device must return empty devices array");

		auto withStatus =
			SendDevicesGet("/api/v1/devices?after=000000000001&deviceWithStatus=true&limit=2");
		Check(withStatus.status == Poco::Net::HTTPResponse::HTTP_OK,
			  "after with deviceWithStatus must return 200");
		auto sws = ExtractSerials(withStatus.body->getArray("devicesWithStatus"));
		Check((sws == std::vector<std::string>{"000000000002", "00000000000a"}),
			  "after with deviceWithStatus must return next two devices");

		auto serialOnly = SendDevicesGet("/api/v1/devices?after=000000000001&serialOnly=true&limit=2");
		Check(serialOnly.status == Poco::Net::HTTPResponse::HTTP_OK,
			  "after with serialOnly must return 200");
		auto snArr = serialOnly.body->getArray("serialNumbers");
		Check(snArr->size() == 2 && snArr->getElement<std::string>(0) == "000000000002" &&
				  snArr->getElement<std::string>(1) == "00000000000a",
			  "after with serialOnly must return next two serialNumbers");

		auto badAfter = SendDevicesGet("/api/v1/devices?after=invalid-serial!");
		Check(badAfter.status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
			  "invalid after parameter must return 400");

		auto badOrderWithAfter =
			SendDevicesGet("/api/v1/devices?after=000000000001&orderBy=firmware:a");
		Check(badOrderWithAfter.status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
			  "conflicting orderBy with after must return 400");
	}

	void TestDeviceToJsonDoesNotQueryStorage() {
		// StorageService() has NOT been started (Pool_ is null).
		// Any call to StorageService()->GetPlatform(...) or IsBlackListed(...)
		// either crashes or fails to reflect Device fields.
		GWObjects::Device dev;
		dev.SerialNumber = "aabbccddeeff";
		dev.DeviceType = "switch";
		dev.blackListed = true;
		dev.Compatible = "edgecore_ecs4100";
		dev.Firmware = "v1.0.0";
		dev.modified = 1700000100;

		Poco::JSON::Object obj;
		dev.to_json(obj);
		Check(obj.getValue<std::string>("serialNumber") == "aabbccddeeff",
			  "to_json must include serialNumber");
		Check(obj.getValue<std::string>("deviceType") == "switch",
			  "to_json must serialize deviceType from Device::DeviceType without Storage SQL");
		Check(obj.getValue<bool>("blackListed") == true,
			  "to_json must serialize blackListed from Device::blackListed without StorageService");

		Poco::JSON::Object statusObj;
		dev.to_json_with_status(statusObj);
		Check(statusObj.getValue<std::string>("serialNumber") == "aabbccddeeff",
			  "to_json_with_status must include serialNumber");
		Check(statusObj.getValue<std::string>("deviceType") == "switch",
			  "to_json_with_status must serialize deviceType without Storage SQL");
		Check(statusObj.getValue<bool>("blackListed") == true,
			  "to_json_with_status must serialize blackListed without StorageService");
		Check(statusObj.getValue<bool>("connected") == false,
			  "to_json_with_status must include connection status fields");
	}

	void TestClosingConnectionKeepsStoredStatusFields() {
		class TestConnection : public AP_Connection {
		  public:
			TestConnection() : AP_Connection(Poco::Logger::root(), nullptr, 1) {
				State_.Connected = true;
				State_.Firmware = "live-firmware";
			}
			void Start() override {}
			void EndConnection() override { Dead_ = true; }
			bool ValidatedDevice() override { return true; }
			void ProcessIncomingFrame() override {}
			bool Send(const std::string &, std::chrono::milliseconds) override { return true; }
		};

		TestConnection connection;
		testConnection = &connection;
		GWObjects::Device dev;
		dev.SerialNumber = "aabbccddeeff";
		dev.Firmware = "stored-firmware";
		dev.locale = "US";
		Poco::JSON::Object live;
		dev.to_json_with_status(live);
		connection.EndConnection();
		Poco::JSON::Object closed;
		dev.to_json_with_status(closed);
		testConnection = nullptr;

		Check(live.getValue<bool>("connected") &&
				  live.getValue<std::string>("firmware") == "live-firmware",
			  "a live session must supply its current firmware");
		Check(!closed.getValue<bool>("connected") &&
				  closed.getValue<std::string>("firmware") == "stored-firmware" &&
				  closed.getValue<std::string>("locale") == "US",
			  "a dead session still in the registry must use stored firmware and locale");
	}

	void TestModifiedAfterPagination() {
		ResetDeviceTables();
		InsertDeviceRow("000000000001", "ap", 199);
		InsertDeviceRow("000000000002", "switch", 200, "property", "venue");
		InsertDeviceRow("000000000003", "olg", 201);
		InsertDeviceRow("000000000004", "ap", 200);
		InsertDeviceRow("000000000005", "ap", 0, "", "", true);

		auto first = SendDevicesGet("/api/v1/devices?modifiedAfter=200&limit=2");
		Check(first.status == Poco::Net::HTTPResponse::HTTP_OK, "delta page must return 200");
		Check(ExtractSerials(first.body->getArray("devices")) ==
				  std::vector<std::string>{"000000000002", "000000000003"},
			  "delta page must include the watermark second and order by serial number");

		auto second =
			SendDevicesGet("/api/v1/devices?modifiedAfter=200&after=000000000003&limit=2");
		Check(second.status == Poco::Net::HTTPResponse::HTTP_OK, "delta cursor must return 200");
		Check(ExtractSerials(second.body->getArray("devices")) ==
				  std::vector<std::string>{"000000000004"},
			  "delta cursor must exclude previously seen and legacy unmodified devices");

		auto count = SendDevicesGet("/api/v1/devices?countOnly=true");
		Check(count.status == Poco::Net::HTTPResponse::HTTP_OK, "legacy count must return 200");
		Check(count.body->getValue<uint64_t>("count") == 5, "legacy count includes all devices");

		for (const std::string query : {"", "&after=000000000001", "&modifiedAfter=200",
									   "&modifiedAfter=200&after=000000000002"}) {
			auto filteredCount = SendDevicesGet(
				"/api/v1/devices?countOnly=true&includeProvisioned=false" + query);
			auto filteredList = SendDevicesGet("/api/v1/devices?includeProvisioned=false" + query);
			auto filteredSerials = SendDevicesGet(
				"/api/v1/devices?serialOnly=true&includeProvisioned=false" + query);
			auto size = filteredList.body->getArray("devices")->size();
			Check(filteredCount.body->getValue<uint64_t>("count") == size &&
					  filteredSerials.body->getArray("serialNumbers")->size() == size,
				  "count, device list and serial list must filter provisioned devices identically");
		}

		auto oversized = SendDevicesGet("/api/v1/devices?modifiedAfter=9223372036854775808");
		Check(oversized.status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
			  "modifiedAfter outside the signed database range must return 400");
	}

	void TestIncompatiblePaginationModes() {
		for (const std::string mode : {"select=000000000001", "health=true",
									  "connectionStatistics=true", "orderSpec=true"}) {
			const std::string uri = "/api/v1/devices?" + mode;
			Check(SendDevicesGet(uri).status == Poco::Net::HTTPResponse::HTTP_OK,
				  "standalone mode must keep working: " + mode);
			for (const std::string cursor : {"&after=000000000001", "&modifiedAfter=0",
											 "&modifiedAfter=200"}) {
				Check(SendDevicesGet(uri + cursor).status ==
						  Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
					  "incompatible pagination mode must return 400: " + mode + cursor);
			}
		}
	}

	void TestContactUpdatesAppearInDelta() {
		ResetDeviceTables();
		std::string serial = "000000000001";
		InsertDeviceRow(serial, "ap", 0, "", "", true);
		const auto watermark = std::time(nullptr);
		const auto uri = "/api/v1/devices?deviceWithStatus=true&modifiedAfter=" +
						 std::to_string(watermark);

		Check(StorageService()->SetDeviceLastRecordedContact(serial, 123),
			  "last recorded contact update must succeed");
		Check(StorageService()->SetDeviceLastRecordedContact(serial, 122),
			  "a late contact from an older session must be accepted");
		auto devices = SendDevicesGet(uri).body->getArray("devicesWithStatus");
		Check(devices->size() == 1, "a disconnect must appear in the delta");
		const auto device = devices->getObject(0);
		Check(device->getValue<uint64_t>("lastRecordedContact") == 123,
			  "a late disconnect must leave the latest recorded contact intact");

		GWObjects::Device stale;
		Check(StorageService()->GetDevice(serial, stale), "metadata snapshot must load");
		Check(StorageService()->SetDeviceLastRecordedContact(serial, 124),
			  "a newer disconnect must record its contact");
		stale.Owner = "new owner";
		Check(StorageService()->UpdateDevice(stale), "metadata update must succeed");
		const auto updated = SendDevicesGet(uri).body->getArray("devicesWithStatus")->getObject(0);
		Check(updated->getValue<uint64_t>("lastRecordedContact") == 124 &&
				  updated->getValue<std::string>("owner") == "new owner",
			  "a metadata update must preserve contact recorded after it read the device");

		auto session = StorageService()->Pool().get();
		session << "UPDATE Devices SET modified=4102444800", Poco::Data::Keywords::now;
		Check(StorageService()->SetDeviceLastRecordedContact(session, serial, 124),
			  "a repeated contact must succeed");
		int changedRows = -1;
		session << "SELECT changes()", Poco::Data::Keywords::into(changedRows),
			Poco::Data::Keywords::now;
		Check(changedRows == 0, "already-recorded contact and watermark must not rewrite the row");
	}

	void TestDeviceMutationsAppearInDelta() {
		ResetDeviceTables();
		std::string serial = "000000000001";
		InsertDeviceRow(serial, "ap", 100);
		const auto uri = "/api/v1/devices?modifiedAfter=" + std::to_string(std::time(nullptr));
		auto session = StorageService()->Pool().get();
		auto resetModified = [&] {
			session << "UPDATE Devices SET modified=100", Poco::Data::Keywords::now;
		};

		Check(StorageService()->MarkDeviceModified(session, serial),
			  "a connection without changed device details must update the watermark");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "a connected device must appear in the delta");

		resetModified();
		GWObjects::BlackListedDevice entry{};
		entry.serialNumber = serial;
		entry.reason = "test";
		Check(StorageService()->AddBlackListDevice(entry), "blacklist add must succeed");
		auto devices = SendDevicesGet(uri).body->getArray("devices");
		Check(devices->size() == 1 && devices->getObject(0)->getValue<bool>("blackListed"),
			  "new blacklist membership must appear in the delta");

		resetModified();
		Check(StorageService()->DeleteBlackListDevice(serial), "blacklist removal must succeed");
		devices = SendDevicesGet(uri).body->getArray("devices");
		Check(devices->size() == 1 && !devices->getObject(0)->getValue<bool>("blackListed"),
			  "removed blacklist membership must appear in the delta");

		resetModified();
		std::string config;
		uint64_t uuid = 0;
		Check(StorageService()->ExistingConfiguration(serial, 0, config, uuid),
			  "configuration download must succeed");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "configuration download must appear in the delta");

		const uint64_t newerWatermark = 4102444800;
		session << "UPDATE Devices SET modified=4102444800, LastConfigurationDownload=1",
			Poco::Data::Keywords::now;
		Check(StorageService()->ExistingConfiguration(serial, 0, config, uuid),
			  "a download must succeed after a newer inventory mutation");
		const auto newerDelta =
			SendDevicesGet("/api/v1/devices?modifiedAfter=" + std::to_string(newerWatermark));
		Check(newerDelta.body->getArray("devices")->size() == 1,
			  "configuration download must preserve the newer watermark");

		resetModified();
		Check(StorageService()->SetPendingDeviceConfiguration(serial, config, uuid),
			  "pending configuration must be saved");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "pending configuration must appear in the delta");

		resetModified();
		Check(StorageService()->CompleteDeviceConfigurationChange(serial),
			  "configuration change must complete");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "completed configuration must appear in the delta");

		resetModified();
		Check(StorageService()->RollbackDeviceConfigurationChange(serial),
			  "configuration rollback must succeed");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "configuration rollback must appear in the delta");

		resetModified();
		LockedDbSession deviceSession;
		std::string password = "test-password";
		Check(StorageService()->SetDevicePassword(deviceSession, serial, password),
			  "password update must succeed");
		Check(SendDevicesGet(uri).body->getArray("devices")->size() == 1,
			  "password update must appear in the delta");
		password = "Test-password";
		Check(StorageService()->SetDevicePassword(deviceSession, serial, password),
			  "case-only password change must succeed");
		GWObjects::Device updated;
		Check(StorageService()->GetDevice(serial, updated) && updated.DevicePassword == password,
			  "password updates must preserve the provided case");
	}

} // namespace

int main() {
	TestDeviceToJsonDoesNotQueryStorage();
	TestClosingConnectionKeepsStoredStatusFields();

	g_test_data_dir = Poco::TemporaryFile::tempName();
	std::filesystem::create_directories(g_test_data_dir);
	{
		std::ofstream reg(g_test_data_dir + "/registry.json");
		reg << "{\"script_db_initialized\":true}";
	}
	class TestApp : public Poco::Util::Application {};
	CreateLegacyDevicesTable();
	TestApp app;
	StorageService()->initialize(app);
	Check(StorageService()->Start() == 0, "StorageService must start on SQLite");

	TestCompositeModifiedSerialIndex();
	TestAfterKeysetPaginationAndBlacklist();
	TestModifiedAfterPagination();
	TestIncompatiblePaginationModes();
	TestContactUpdatesAppearInDelta();
	TestDeviceMutationsAppearInDelta();

	StorageService()->Stop();
	std::filesystem::remove_all(g_test_data_dir);

	std::cout << "All devices_delta_test checks passed.\n";
	return 0;
}
