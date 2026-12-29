//
// Created by stephane bourque on 2023-02-03.
//

#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <ConfigureOutcomeEvaluator.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <RESTObjects/RESTAPI_GWobjects.h>
#include <framework/KafkaManager.h>

namespace OpenWifi {

	class GWKafkaEvents {
	  public:
		GWKafkaEvents(std::uint64_t serialNumber, const std::string &type,
					  std::uint64_t timestamp)
			: serialNumber_(serialNumber), type_(type), timestamp_(timestamp) {
			payload_ = Poco::SharedPtr<Poco::JSON::Object>(new Poco::JSON::Object);
		}
		void Send();
		[[nodiscard]] inline std::uint64_t Serial() const { return serialNumber_;};

	  protected:
		std::uint64_t serialNumber_;
		std::string type_;
		std::uint64_t timestamp_ = 0;
		Poco::JSON::Object::Ptr payload_;
	};

	class DeviceFirmwareChangeKafkaEvent : public GWKafkaEvents {
	  public:
		DeviceFirmwareChangeKafkaEvent(std::uint64_t serialNumber, std::uint64_t timestamp,
									   const std::string &oldFirmware,
									   const std::string &newFirmware)
			: GWKafkaEvents(serialNumber, "unit.firmware_change", timestamp),
			  oldFirmware_(oldFirmware), newFirmware_(newFirmware) {}

		~DeviceFirmwareChangeKafkaEvent() {
			payload_->set("oldFirmware", oldFirmware_);
			payload_->set("newFirmware", newFirmware_);
			Send();
		}

	  private:
		std::string oldFirmware_, newFirmware_;
	};

	struct ConfigurationChangeKafkaDetails {
		std::string CommandUUID;
		std::uint64_t ConfigurationUUID = 0;
		std::string EventId;
		std::string Status;
		std::optional<std::int64_t> ErrorCode;
		std::string ErrorText;
	};

	class DeviceConfigurationChangeKafkaEvent : public GWKafkaEvents {
	  public:
		DeviceConfigurationChangeKafkaEvent(std::uint64_t serialNumber,
											std::uint64_t timestamp,
											const Poco::JSON::Object::Ptr config)
			: GWKafkaEvents(serialNumber, "unit.configuration_change", timestamp),
			  config_(config) {}

		DeviceConfigurationChangeKafkaEvent(std::uint64_t serialNumber,
											std::uint64_t timestamp,
											const Poco::JSON::Object::Ptr config,
											ConfigurationChangeKafkaDetails details)
			: GWKafkaEvents(serialNumber, "unit.configuration_change", timestamp),
			  config_(config), details_(std::move(details)) {}

		void PopulatePayload(std::uint64_t maxPayloadSize);
		[[nodiscard]] bool ShouldEmit() const;
		[[nodiscard]] bool Publish() noexcept;
		[[nodiscard]] const Poco::JSON::Object::Ptr &Payload() const { return payload_; }

		~DeviceConfigurationChangeKafkaEvent();

	private:
		Poco::JSON::Object::Ptr config_;
		ConfigurationChangeKafkaDetails details_;
		bool published_ = false;
	};

	enum class ConfigureKafkaFailureStage { Prepare, Serialize, Enqueue };
	void SetConfigureKafkaFailureHookForTest(std::function<void(ConfigureKafkaFailureStage)> Hook);
	void SetConfigureKafkaLogHookForTest(std::function<void()> Hook);

	void EmitConfigureOutcomeKafkaEvent(const std::string &serialNumber, std::uint64_t timestamp,
										const std::string &commandUUID,
										std::uint64_t configurationUUID,
										const ConfigureOutcomeDecision &decision,
										const Poco::JSON::Object::Ptr &config);

	void EmitConfigureTimeoutKafkaEvent(const std::string &serialNumber, std::uint64_t timestamp,
										const std::string &commandUUID,
										std::uint64_t configurationUUID);

	class DeviceBlacklistedKafkaEvent : public GWKafkaEvents {
	  public:
		explicit DeviceBlacklistedKafkaEvent(std::uint64_t serialNumber,
											 std::uint64_t timestamp, const std::string &reason,
											 const std::string &author, std::uint64_t created,
											 std::string &IP)
			: GWKafkaEvents(serialNumber, "blacklisted_device", timestamp), reason_(reason),
			  author_(author), created_(created), IP_(IP) {}

		~DeviceBlacklistedKafkaEvent() {
			payload_->set("reason", reason_);
			payload_->set("author", author_);
			payload_->set("created", created_);
			payload_->set("ipaddress", IP_);
			Send();
		}

	  private:
		std::string reason_, author_;
		std::uint64_t created_;
		std::string IP_;
	};

	class DeviceLogKafkaEvent : public GWKafkaEvents {
	  public:
		explicit DeviceLogKafkaEvent( const GWObjects::DeviceLog &L)
			: GWKafkaEvents(Utils::MACToInt(L.SerialNumber), "device_log", L.Recorded),
			  DL_(L)
		{
		}

		~DeviceLogKafkaEvent() {
			DL_.to_json(*payload_);
			Send();
		}

	  private:
		GWObjects::DeviceLog	DL_;
	};

} // namespace OpenWifi
