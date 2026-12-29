//
// Created by stephane bourque on 2023-02-03.
//

#include "GWKafkaEvents.h"

#include <atomic>
#include <mutex>

#include "fmt/format.h"
#include "framework/MicroServiceFuncs.h"

namespace OpenWifi {

	namespace {
		std::mutex GConfigureKafkaHookMutex;
		std::atomic_bool GHasConfigureKafkaHooks{false};
		std::function<void(ConfigureKafkaFailureStage)> GConfigureKafkaFailureHookForTest;
		std::function<void()> GConfigureKafkaLogHookForTest;

		void InvokeFailureHookForTest(ConfigureKafkaFailureStage Stage) {
			if (!GHasConfigureKafkaHooks.load(std::memory_order_acquire)) {
				return;
			}
			std::function<void(ConfigureKafkaFailureStage)> Hook;
			{
				std::lock_guard Lock(GConfigureKafkaHookMutex);
				Hook = GConfigureKafkaFailureHookForTest;
			}
			if (Hook) {
				Hook(Stage);
			}
		}

		void InvokeLogHookForTest() {
			if (!GHasConfigureKafkaHooks.load(std::memory_order_acquire)) {
				return;
			}
			std::function<void()> Hook;
			{
				std::lock_guard Lock(GConfigureKafkaHookMutex);
				Hook = GConfigureKafkaLogHookForTest;
			}
			if (Hook) {
				Hook();
			}
		}

		void LogConfigureKafkaFailure(const std::string &Serial, const std::string &CommandUUID,
									  const char *Stage, const char *Category) noexcept {
			try {
				InvokeLogHookForTest();
				poco_warning(
					KafkaManager()->Logger(),
					fmt::format("CONFIG-KAFKA({}): Failed during {} stage for commandUUID={} ({})",
								Serial, Stage, CommandUUID, Category));
			} catch (...) {
			}
		}

		void LogConfigureKafkaFailure(std::uint64_t SerialNumber, const std::string &CommandUUID,
									  const char *Stage, const char *Category) noexcept {
			try {
				InvokeLogHookForTest();
				poco_warning(
					KafkaManager()->Logger(),
					fmt::format("CONFIG-KAFKA({}): Failed during {} stage for commandUUID={} ({})",
								Utils::IntToSerialNumber(SerialNumber), Stage, CommandUUID,
								Category));
			} catch (...) {
			}
		}
	} // namespace

	void SetConfigureKafkaFailureHookForTest(
		std::function<void(ConfigureKafkaFailureStage)> Hook) {
		std::lock_guard Lock(GConfigureKafkaHookMutex);
		GConfigureKafkaFailureHookForTest = std::move(Hook);
		GHasConfigureKafkaHooks.store(static_cast<bool>(GConfigureKafkaFailureHookForTest) ||
										  static_cast<bool>(GConfigureKafkaLogHookForTest),
									  std::memory_order_release);
	}

	void SetConfigureKafkaLogHookForTest(std::function<void()> Hook) {
		std::lock_guard Lock(GConfigureKafkaHookMutex);
		GConfigureKafkaLogHookForTest = std::move(Hook);
		GHasConfigureKafkaHooks.store(static_cast<bool>(GConfigureKafkaFailureHookForTest) ||
										  static_cast<bool>(GConfigureKafkaLogHookForTest),
									  std::memory_order_release);
	}

	void GWKafkaEvents::Send() {
		if (KafkaManager()->Enabled()) {
			Poco::JSON::Object Event;
			Event.set("type", type_);
			Event.set("timestamp", timestamp_);
			Event.set("payload", payload_);
			KafkaManager()->PostMessage(KafkaTopics::DEVICE_EVENT_QUEUE,
										Utils::IntToSerialNumber(serialNumber_), Event);
		}
	}

	void DeviceConfigurationChangeKafkaEvent::PopulatePayload(std::uint64_t maxPayloadSize) {
		payload_->set("serialNumber", Utils::IntToSerialNumber(serialNumber_));
		if (!details_.CommandUUID.empty()) {
			payload_->set("commandUUID", details_.CommandUUID);
		}
		if (details_.ConfigurationUUID > 0) {
			payload_->set("configurationUUID", details_.ConfigurationUUID);
		}
		if (!details_.Status.empty()) {
			const std::string EventId =
				details_.EventId.empty() ? MicroServiceCreateUUID() : details_.EventId;
			payload_->set("eventId", EventId);
			payload_->set("status", details_.Status);
		}
		if (details_.ErrorCode.has_value()) {
			payload_->set("errorCode", static_cast<Poco::Int64>(*details_.ErrorCode));
		}
		if (!details_.ErrorText.empty()) {
			payload_->set("errorText", details_.ErrorText);
		}

		// Only emit configuration payload on success (failed/timedout pass config_ == nullptr).
		if (config_ != nullptr) {
			std::ostringstream os;
			config_->stringify(os);
			if (os.str().size() + 1024 > maxPayloadSize) {
				payload_->set("configuration", "{}");
				payload_->set("configurationTooBig", true);
			} else {
				payload_->set("configuration", *config_);
			}
		}
	}

	bool DeviceConfigurationChangeKafkaEvent::ShouldEmit() const {
		if (details_.Status == "failed" || details_.Status == "timedout") {
			return MicroServiceConfigGetBool("configure.kafka.emit_non_success", true);
		}
		return true;
	}

	bool DeviceConfigurationChangeKafkaEvent::Publish() noexcept {
		if (published_) {
			return true;
		}
		published_ = true;

		const char *Stage = "prepare";
		try {
			InvokeFailureHookForTest(ConfigureKafkaFailureStage::Prepare);
			if (!ShouldEmit()) {
				return true;
			}
			Stage = "serialize";
			InvokeFailureHookForTest(ConfigureKafkaFailureStage::Serialize);
			PopulatePayload(KafkaManager()->KafkaManagerMaximumPayloadSize());

			Stage = "enqueue";
			InvokeFailureHookForTest(ConfigureKafkaFailureStage::Enqueue);
			Send();
			return true;
		} catch (const Poco::Exception &) {
			LogConfigureKafkaFailure(serialNumber_, details_.CommandUUID, Stage,
									 "Poco::Exception");
		} catch (const std::exception &) {
			LogConfigureKafkaFailure(serialNumber_, details_.CommandUUID, Stage, "std::exception");
		} catch (...) {
			LogConfigureKafkaFailure(serialNumber_, details_.CommandUUID, Stage, "unknown");
		}
		return false;
	}

	DeviceConfigurationChangeKafkaEvent::~DeviceConfigurationChangeKafkaEvent() {
		if (!published_) {
			(void)Publish();
		}
	}

	void EmitConfigureOutcomeKafkaEvent(const std::string &serialNumber, std::uint64_t timestamp,
										const std::string &commandUUID,
										std::uint64_t configurationUUID,
										const ConfigureOutcomeDecision &decision,
										const Poco::JSON::Object::Ptr &config) {
		try {
			ConfigurationChangeKafkaDetails Details;
			Details.CommandUUID = commandUUID;
			Details.ConfigurationUUID = configurationUUID;
			Details.EventId = MicroServiceCreateUUID();
			Details.Status = decision.CanonicalSuccess ? "success" : "failed";
			Details.ErrorCode = decision.KafkaErrorCode;
			if (!decision.CanonicalSuccess ||
				(decision.KafkaErrorCode.has_value() && *decision.KafkaErrorCode != 0)) {
				Details.ErrorText = decision.SanitizedErrorText;
			}
			DeviceConfigurationChangeKafkaEvent KEvent(
				Utils::SerialNumberToInt(serialNumber), timestamp,
				decision.CanonicalSuccess ? config : nullptr, std::move(Details));
			(void)KEvent.Publish();
		} catch (const Poco::Exception &) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "Poco::Exception");
		} catch (const std::exception &) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "std::exception");
		} catch (...) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "unknown");
		}
	}

	void EmitConfigureTimeoutKafkaEvent(const std::string &serialNumber, std::uint64_t timestamp,
										const std::string &commandUUID,
										std::uint64_t configurationUUID) {
		try {
			ConfigurationChangeKafkaDetails Details;
			Details.CommandUUID = commandUUID;
			Details.ConfigurationUUID = configurationUUID;
			Details.EventId = MicroServiceCreateUUID();
			Details.Status = "timedout";
			Details.ErrorCode = -1;
			Details.ErrorText = "Command timed out";
			DeviceConfigurationChangeKafkaEvent KEvent(
				Utils::SerialNumberToInt(serialNumber), timestamp, nullptr, std::move(Details));
			(void)KEvent.Publish();
		} catch (const Poco::Exception &) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "Poco::Exception");
		} catch (const std::exception &) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "std::exception");
		} catch (...) {
			LogConfigureKafkaFailure(serialNumber, commandUUID, "prepare", "unknown");
		}
	}

} // namespace OpenWifi
