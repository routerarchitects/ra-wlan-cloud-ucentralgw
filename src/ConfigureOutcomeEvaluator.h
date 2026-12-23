/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "Poco/Dynamic/Var.h"
#include "Poco/JSON/Object.h"

namespace OpenWifi {

	struct SanitizedRejectedItem {
		std::string parameter;
		std::string reason;
	};

	struct ConfigureCommandMetadata {
		std::uint64_t ConfigurationUUID = 0;
		Poco::JSON::Object::Ptr Config;
		bool HasValidUUID = false;
	};

	struct ConfigureOutcomeDecision {
		bool ValidEnvelopeAndIdentity = false;
		bool HasExplicitError = false;
		std::uint64_t ExplicitErrorCode = 0;
		bool CanonicalSuccess = false;
		bool ShouldRollbackDevices = false;
		bool ForceCommandFailed = false;
		std::optional<std::int64_t> KafkaErrorCode;
		std::string SanitizedErrorText;
		std::vector<SanitizedRejectedItem> Rejected;
	};

	[[nodiscard]] bool TryParseUint64Strict(const Poco::Dynamic::Var &Value, std::uint64_t &Out);
	[[nodiscard]] bool TryParsePositiveUint64Strict(const Poco::Dynamic::Var &Value,
													std::uint64_t &Out);
	[[nodiscard]] std::string NormalizeSerialForComparison(const std::string &Serial);
	[[nodiscard]] std::string SanitizeConfigureMessageText(const std::string &Input,
														   std::size_t MaxLen = 512);
	[[nodiscard]] bool ExtractConfigureMetadata(const std::string &DetailsJson,
												ConfigureCommandMetadata &Out);
	[[nodiscard]] std::vector<SanitizedRejectedItem>
	ExtractSanitizedRejected(const Poco::JSON::Object::Ptr &ResultObj,
							 const Poco::JSON::Object::Ptr &StatusObj);

	void EvaluateConfigureReply(const std::string &ExpectedSerial,
								std::uint64_t ExpectedConfigUUID,
								const Poco::JSON::Object::Ptr &RpcAnswer,
								bool AllowError1AsSuccess, ConfigureOutcomeDecision &Out);

} // namespace OpenWifi
