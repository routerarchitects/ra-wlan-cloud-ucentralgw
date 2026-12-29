/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 */

#include "ConfigureOutcomeEvaluator.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstring>
#include <limits>
#include <sstream>

#include "Poco/Exception.h"
#include "Poco/JSON/Array.h"
#include "Poco/JSON/Parser.h"
#include "Poco/String.h"
#include "framework/ow_constants.h"

namespace OpenWifi::Utils {
	bool NormalizeMac(std::string &Mac);
}

namespace OpenWifi {

	namespace {
		constexpr std::size_t kMaxRejectedItems = 32;
		constexpr std::size_t kMaxRejectedFieldLen = 256;

		void TruncateUtf8(std::string &Text, std::size_t MaxBytes) {
			if (Text.size() <= MaxBytes) {
				return;
			}
			std::size_t Cut = MaxBytes;
			while (Cut > 0 && (static_cast<unsigned char>(Text[Cut]) & 0xC0) == 0x80) {
				--Cut;
			}
			Text.resize(Cut);
		}

		std::string CollapseControlChars(const std::string &Input) {
			std::string Out;
			Out.reserve(Input.size());
			bool LastSpace = false;
			for (unsigned char C : Input) {
				if (C < 0x20 || C == 0x7F) {
					if (!LastSpace && !Out.empty()) {
						Out.push_back(' ');
						LastSpace = true;
					}
					continue;
				}
				if (C == ' ') {
					if (!LastSpace && !Out.empty()) {
						Out.push_back(' ');
						LastSpace = true;
					}
					continue;
				}
				Out.push_back(static_cast<char>(C));
				LastSpace = false;
			}
			while (!Out.empty() && Out.back() == ' ') {
				Out.pop_back();
			}
			return Out;
		}

		bool ContainsCaseInsensitive(const std::string &HaystackLower, const char *NeedleLower) {
			return HaystackLower.find(NeedleLower) != std::string::npos;
		}

		std::string RedactSensitiveFragments(const std::string &CleanText) {
			if (CleanText.empty()) {
				return CleanText;
			}
			const std::string Lower = Poco::toLower(CleanText);
			if (ContainsCaseInsensitive(Lower, "-----begin") ||
				ContainsCaseInsensitive(Lower, "private key") ||
				ContainsCaseInsensitive(Lower, "private_key")) {
				return "[REDACTED]";
			}

			static constexpr std::array<const char *, 14> kSensitiveKeys{
				"password", "passphrase", "pre_shared", "pre-shared", "shared_secret",
				"secret",   "psk",        "api_key",    "apikey",     "auth_token",
				"access_token", "credential", "key",    "token"};

			std::string Result = CleanText;
			std::string ResultLower = Lower;
			for (const char *Key : kSensitiveKeys) {
				const std::size_t KeyLen = std::strlen(Key);
				std::size_t Pos = 0;
				while ((Pos = ResultLower.find(Key, Pos)) != std::string::npos) {
					if (Pos > 0 && std::isalnum(static_cast<unsigned char>(ResultLower[Pos - 1]))) {
						Pos += KeyLen;
						continue;
					}
					std::size_t Scan = Pos + KeyLen;
					// Skip optional closing quote / identifier suffix before separator
					while (Scan < Result.size() &&
						   (Result[Scan] == '"' || Result[Scan] == '\'' || Result[Scan] == ']' ||
							Result[Scan] == ' ')) {
						++Scan;
					}
					if (Scan < Result.size() && (Result[Scan] == '=' || Result[Scan] == ':')) {
						++Scan;
						while (Scan < Result.size() && Result[Scan] == ' ') {
							++Scan;
						}
						std::size_t ValueEnd = Scan;
						if (ValueEnd < Result.size() &&
							(Result[ValueEnd] == '"' || Result[ValueEnd] == '\'')) {
							const char Quote = Result[ValueEnd];
							++ValueEnd;
							while (ValueEnd < Result.size() && Result[ValueEnd] != Quote) {
								if (Result[ValueEnd] == '\\' && ValueEnd + 1 < Result.size()) {
									ValueEnd += 2;
								} else {
									++ValueEnd;
								}
							}
							if (ValueEnd < Result.size() && Result[ValueEnd] == Quote) {
								++ValueEnd;
							}
						} else {
							while (ValueEnd < Result.size() && Result[ValueEnd] != ',' &&
								   Result[ValueEnd] != ';' && Result[ValueEnd] != '}' &&
								   Result[ValueEnd] != ')' && Result[ValueEnd] != ' ') {
								++ValueEnd;
							}
						}
						static constexpr const char *kRedacted = "[REDACTED]";
						Result.replace(Scan, ValueEnd - Scan, kRedacted);
						ResultLower = Poco::toLower(Result);
						Pos = Scan + std::strlen(kRedacted);
					} else {
						Pos += KeyLen;
					}
				}
			}
			return Result;
		}

		std::string SanitizeRejectedParameter(const std::string &Input) {
			std::string Clean = CollapseControlChars(Input);
			const std::string Lower = Poco::toLower(Clean);
			static constexpr std::array<const char *, 8> kSensitiveParamHints{
				"password", "passphrase", "secret", "psk", "key", "token", "credential", "cert"};
			bool HasSensitiveName = false;
			for (const char *Hint : kSensitiveParamHints) {
				if (ContainsCaseInsensitive(Lower, Hint)) {
					HasSensitiveName = true;
					break;
				}
			}
			if (HasSensitiveName &&
				(Clean.find('=') != std::string::npos || Clean.find(':') != std::string::npos ||
				 Clean.find('{') != std::string::npos || Clean.find('"') != std::string::npos)) {
				return "[REDACTED_SENSITIVE_PARAMETER]";
			}
			Clean = RedactSensitiveFragments(Clean);
			TruncateUtf8(Clean, kMaxRejectedFieldLen);
			return Clean;
		}

		void AppendRejectedArray(const Poco::JSON::Array::Ptr &Arr,
								 std::vector<SanitizedRejectedItem> &Out) {
			if (!Arr) {
				return;
			}
			for (std::size_t i = 0; i < Arr->size() && Out.size() < kMaxRejectedItems; ++i) {
				const auto &Elem = Arr->get(i);
				if (Elem.isString()) {
					SanitizedRejectedItem Item;
					Item.reason =
						SanitizeConfigureMessageText(Elem.toString(), kMaxRejectedFieldLen);
					if (!Item.reason.empty()) {
						Out.push_back(std::move(Item));
					}
					continue;
				}
				if (!Arr->isObject(i)) {
					continue;
				}
				auto Entry = Arr->getObject(i);
				if (!Entry) {
					continue;
				}
				SanitizedRejectedItem Item;
				if (Entry->has("parameter") && !Entry->isNull("parameter")) {
					if (Entry->get("parameter").isString()) {
						Item.parameter =
							SanitizeRejectedParameter(Entry->get("parameter").toString());
					} else {
						std::ostringstream ParamStream;
						Poco::JSON::Stringifier::stringify(Entry->get("parameter"), ParamStream);
						Item.parameter = SanitizeRejectedParameter(ParamStream.str());
					}
				}
				if (Entry->has("reason") && Entry->get("reason").isString()) {
					Item.reason = SanitizeConfigureMessageText(Entry->get("reason").toString(),
															  kMaxRejectedFieldLen);
				}
				if (!Item.parameter.empty() || !Item.reason.empty()) {
					Out.push_back(std::move(Item));
				}
			}
		}

		std::string FormatRejectedSummary(const std::vector<SanitizedRejectedItem> &Rejected) {
			std::string Summary;
			for (const auto &Item : Rejected) {
				std::string Part;
				if (!Item.parameter.empty() && !Item.reason.empty()) {
					Part = Item.parameter + " (" + Item.reason + ")";
				} else if (!Item.reason.empty()) {
					Part = Item.reason;
				} else {
					Part = Item.parameter;
				}
				if (Part.empty()) {
					continue;
				}
				if (!Summary.empty()) {
					Summary += "; ";
				}
				Summary += Part;
				if (Summary.size() >= 512) {
					TruncateUtf8(Summary, 512);
					break;
				}
			}
			return Summary;
		}

		std::string BuildErrorSummaryWithRejected(
			const std::string &RawStatusText,
			const std::vector<SanitizedRejectedItem> &Rejected, const std::string &FallbackText) {
			const std::string RejectedSummary = FormatRejectedSummary(Rejected);
			std::string Combined;
			if (!RawStatusText.empty() && !RejectedSummary.empty()) {
				Combined = (RawStatusText == RejectedSummary)
							   ? RawStatusText
							   : (RawStatusText + ": " + RejectedSummary);
			} else if (!RejectedSummary.empty()) {
				Combined = RejectedSummary;
			} else if (!RawStatusText.empty()) {
				Combined = RawStatusText;
			} else {
				Combined = FallbackText;
			}
			TruncateUtf8(Combined, 512);
			return Combined;
		}

		bool TryParseInt64Strict(const Poco::Dynamic::Var &Value, std::int64_t &Out) {
			if (Value.isEmpty() || Value.isBoolean() || Value.isString() || !Value.isInteger()) {
				return false;
			}
			try {
				if (Value.isSigned()) {
					Out = Value.convert<Poco::Int64>();
					return true;
				}
				const auto UnsignedVal = Value.convert<Poco::UInt64>();
				if (UnsignedVal > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
					return false;
				}
				Out = static_cast<std::int64_t>(UnsignedVal);
				return true;
			} catch (const Poco::Exception &) {
				return false;
			} catch (...) {
				return false;
			}
		}
	} // namespace

	bool TryParseUint64Strict(const Poco::Dynamic::Var &Value, std::uint64_t &Out) {
		if (Value.isEmpty() || Value.isBoolean() || Value.isString() || !Value.isInteger()) {
			return false;
		}
		try {
			if (Value.isSigned()) {
				const auto SignedVal = Value.convert<Poco::Int64>();
				if (SignedVal < 0) {
					return false;
				}
				Out = static_cast<std::uint64_t>(SignedVal);
				return true;
			}
			Out = Value.convert<Poco::UInt64>();
			return true;
		} catch (const Poco::Exception &) {
			return false;
		} catch (...) {
			return false;
		}
	}

	bool TryParsePositiveUint64Strict(const Poco::Dynamic::Var &Value, std::uint64_t &Out) {
		std::uint64_t Parsed = 0;
		if (!TryParseUint64Strict(Value, Parsed) || Parsed == 0) {
			return false;
		}
		Out = Parsed;
		return true;
	}

	std::string NormalizeSerialForComparison(const std::string &Serial) {
		std::string Normalized = Serial;
		if (Utils::NormalizeMac(Normalized)) {
			return Normalized;
		}
		std::string Fallback;
		Fallback.reserve(Serial.size());
		for (unsigned char C : Serial) {
			if (std::isxdigit(C)) {
				Fallback.push_back(static_cast<char>(std::tolower(C)));
			} else if (C != ':' && C != '-' && !std::isspace(C)) {
				return "";
			}
		}
		return Fallback;
	}

	std::string SanitizeConfigureMessageText(const std::string &Input, std::size_t MaxLen) {
		std::string Clean = RedactSensitiveFragments(CollapseControlChars(Input));
		TruncateUtf8(Clean, MaxLen);
		return Clean;
	}

	bool ExtractConfigureMetadata(const std::string &DetailsJson, ConfigureCommandMetadata &Out) {
		Out = ConfigureCommandMetadata{};
		if (DetailsJson.empty()) {
			return false;
		}
		try {
			Poco::JSON::Parser Parser;
			auto Parsed = Parser.parse(DetailsJson);
			if (Parsed.type() != typeid(Poco::JSON::Object::Ptr)) {
				return false;
			}
			auto DetailsObj = Parsed.extract<Poco::JSON::Object::Ptr>();
			if (!DetailsObj || !DetailsObj->has(uCentralProtocol::UUID)) {
				return false;
			}
			if (!TryParsePositiveUint64Strict(DetailsObj->get(uCentralProtocol::UUID),
											 Out.ConfigurationUUID)) {
				return false;
			}
			if (DetailsObj->has(uCentralProtocol::CONFIG) &&
				DetailsObj->isObject(uCentralProtocol::CONFIG)) {
				Out.Config = DetailsObj->getObject(uCentralProtocol::CONFIG);
			}
			Out.HasValidUUID = true;
			return true;
		} catch (const Poco::Exception &) {
			return false;
		} catch (...) {
			return false;
		}
	}

	std::vector<SanitizedRejectedItem>
	ExtractSanitizedRejected(const Poco::JSON::Object::Ptr &ResultObj,
							 const Poco::JSON::Object::Ptr &StatusObj) {
		std::vector<SanitizedRejectedItem> Rejected;
		if (StatusObj && StatusObj->has("rejected") && StatusObj->isArray("rejected")) {
			AppendRejectedArray(StatusObj->getArray("rejected"), Rejected);
		}
		if (Rejected.empty() && ResultObj && ResultObj->has("rejected") &&
			ResultObj->isArray("rejected")) {
			AppendRejectedArray(ResultObj->getArray("rejected"), Rejected);
		}
		return Rejected;
	}

	void EvaluateConfigureReply(const std::string &ExpectedSerial,
								std::uint64_t ExpectedConfigUUID,
								const Poco::JSON::Object::Ptr &RpcAnswer,
								bool AllowError1AsSuccess, ConfigureOutcomeDecision &Out) {
		Out = ConfigureOutcomeDecision{};

		// F7: Preserve correlated top-level JSON-RPC error code and sanitized message.
		if (RpcAnswer && !RpcAnswer->has(uCentralProtocol::RESULT) &&
			RpcAnswer->has(uCentralProtocol::ERROR) &&
			RpcAnswer->isObject(uCentralProtocol::ERROR)) {
			auto ErrorObj = RpcAnswer->getObject(uCentralProtocol::ERROR);
			std::int64_t RpcErrorCode = -1;
			std::string RpcErrorMsg;
			if (ErrorObj) {
				if (ErrorObj->has("code")) {
					std::int64_t ParsedCode = 0;
					if (TryParseInt64Strict(ErrorObj->get("code"), ParsedCode)) {
						RpcErrorCode = ParsedCode;
					}
				}
				if (ErrorObj->has("message") && ErrorObj->get("message").isString()) {
					RpcErrorMsg = SanitizeConfigureMessageText(
						ErrorObj->get("message").toString());
				}
			}
			Out.ValidEnvelopeAndIdentity = false;
			Out.CanonicalSuccess = false;
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = RpcErrorCode;
			Out.SanitizedErrorText =
				RpcErrorMsg.empty() ? "JSON-RPC error from device" : RpcErrorMsg;
			return;
		}

		if (!RpcAnswer || !RpcAnswer->has(uCentralProtocol::RESULT) ||
			!RpcAnswer->isObject(uCentralProtocol::RESULT)) {
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = -1;
			Out.SanitizedErrorText = "Invalid response from device: missing result";
			return;
		}

		auto ResultObj = RpcAnswer->getObject(uCentralProtocol::RESULT);
		if (!ResultObj) {
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = -1;
			Out.SanitizedErrorText = "Invalid response from device: null result";
			return;
		}

		if (!ResultObj->has(uCentralProtocol::STATUS) ||
			!ResultObj->isObject(uCentralProtocol::STATUS)) {
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = -1;
			Out.SanitizedErrorText = "Invalid response from device: missing status";
			return;
		}

		auto StatusObj = ResultObj->getObject(uCentralProtocol::STATUS);
		std::string RawStatusText;
		if (StatusObj && StatusObj->has(uCentralProtocol::TEXT) &&
			StatusObj->get(uCentralProtocol::TEXT).isString()) {
			RawStatusText = SanitizeConfigureMessageText(
				StatusObj->get(uCentralProtocol::TEXT).toString());
		}

		if (!StatusObj || !StatusObj->has(uCentralProtocol::ERROR) ||
			!TryParseUint64Strict(StatusObj->get(uCentralProtocol::ERROR),
								  Out.ExplicitErrorCode)) {
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = -1;
			Out.SanitizedErrorText = RawStatusText.empty()
										 ? "Invalid response from device: missing or malformed status.error"
										 : RawStatusText;
			return;
		}
		Out.HasExplicitError = true;

		if (Out.ExplicitErrorCode != 0) {
			Out.Rejected = ExtractSanitizedRejected(ResultObj, StatusObj);
		}

		const std::string ExpectedNorm = NormalizeSerialForComparison(ExpectedSerial);
		bool SerialMatched = false;
		if (ResultObj->has(uCentralProtocol::SERIAL) &&
			ResultObj->get(uCentralProtocol::SERIAL).isString() && !ExpectedNorm.empty()) {
			const std::string ReplyNorm = NormalizeSerialForComparison(
				ResultObj->get(uCentralProtocol::SERIAL).toString());
			SerialMatched = (!ReplyNorm.empty() && ReplyNorm == ExpectedNorm);
		}

		std::uint64_t ReplyUUID = 0;
		const bool UUIDMatched =
			(ExpectedConfigUUID > 0 && ResultObj->has(uCentralProtocol::UUID) &&
			 TryParsePositiveUint64Strict(ResultObj->get(uCentralProtocol::UUID), ReplyUUID) &&
			 ReplyUUID == ExpectedConfigUUID);

		if (!SerialMatched || !UUIDMatched) {
			// F9: Identity mismatch always reports errorCode=-1 rather than leaking a foreign status.error.
			Out.ValidEnvelopeAndIdentity = false;
			Out.CanonicalSuccess = false;
			Out.ShouldRollbackDevices = true;
			Out.ForceCommandFailed = true;
			Out.KafkaErrorCode = -1;
			if (!SerialMatched && !UUIDMatched) {
				Out.SanitizedErrorText =
					"Confirmation mismatch: device response serial and uuid invalid or mismatched";
			} else if (!SerialMatched) {
				Out.SanitizedErrorText =
					"Confirmation mismatch: device response serial invalid or mismatched";
			} else {
				Out.SanitizedErrorText =
					"Confirmation mismatch: device response uuid invalid or mismatched";
			}
			return;
		}

		Out.ValidEnvelopeAndIdentity = true;

		if (Out.ExplicitErrorCode == 0) {
			Out.CanonicalSuccess = true;
			Out.ShouldRollbackDevices = false;
			Out.ForceCommandFailed = false;
			Out.SanitizedErrorText = RawStatusText;
			return;
		}

		if (Out.ExplicitErrorCode == 1) {
			Out.CanonicalSuccess = AllowError1AsSuccess;
			Out.ShouldRollbackDevices = false;
			Out.ForceCommandFailed = false;
			Out.KafkaErrorCode = 1;
			Out.SanitizedErrorText = BuildErrorSummaryWithRejected(
				RawStatusText, Out.Rejected, "Configuration applied with rejected parameters");
			return;
		}

		// Explicit rejection codes >= 2 (e.g. 2, 4, ...)
		Out.CanonicalSuccess = false;
		Out.ShouldRollbackDevices = true;
		Out.ForceCommandFailed = false;
		Out.KafkaErrorCode = static_cast<std::int64_t>(Out.ExplicitErrorCode);
		Out.SanitizedErrorText = BuildErrorSummaryWithRejected(
			RawStatusText, Out.Rejected,
			"Configuration rejected by device (error=" + std::to_string(Out.ExplicitErrorCode) +
				")");
	}

} // namespace OpenWifi
