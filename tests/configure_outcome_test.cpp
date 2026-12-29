/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 */

#include <cassert>
#include <cstdint>
#include <iostream>
#include <string>

#include "Poco/JSON/Object.h"
#include "Poco/JSON/Parser.h"
#include "Poco/String.h"

#include "ConfigureOutcomeEvaluator.h"

namespace OpenWifi::Utils {
	bool NormalizeMac(std::string &Mac) {
		Poco::replaceInPlace(Mac, ":", "");
		Poco::replaceInPlace(Mac, "-", "");
		if (Mac.size() != 12)
			return false;
		for (const auto &i : Mac) {
			if (!std::isxdigit(static_cast<unsigned char>(i)))
				return false;
		}
		Poco::toLowerInPlace(Mac);
		return true;
	}
} // namespace OpenWifi::Utils

namespace {
	Poco::JSON::Object::Ptr ParseJson(const std::string &Text) {
		Poco::JSON::Parser P;
		return P.parse(Text).extract<Poco::JSON::Object::Ptr>();
	}

	bool IsValidUtf8(const std::string &S) {
		std::size_t i = 0;
		while (i < S.size()) {
			const unsigned char b0 = static_cast<unsigned char>(S[i]);
			if (b0 <= 0x7F) {
				++i;
			} else if ((b0 & 0xE0) == 0xC0) {
				if (i + 1 >= S.size() || b0 < 0xC2 ||
					(static_cast<unsigned char>(S[i + 1]) & 0xC0) != 0x80)
					return false;
				i += 2;
			} else if ((b0 & 0xF0) == 0xE0) {
				if (i + 2 >= S.size())
					return false;
				const unsigned char b1 = static_cast<unsigned char>(S[i + 1]);
				const unsigned char b2 = static_cast<unsigned char>(S[i + 2]);
				if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 ||
					(b0 == 0xE0 && b1 < 0xA0) || (b0 == 0xED && b1 >= 0xA0))
					return false;
				i += 3;
			} else if ((b0 & 0xF8) == 0xF0) {
				if (i + 3 >= S.size())
					return false;
				const unsigned char b1 = static_cast<unsigned char>(S[i + 1]);
				const unsigned char b2 = static_cast<unsigned char>(S[i + 2]);
				const unsigned char b3 = static_cast<unsigned char>(S[i + 3]);
				if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80 ||
					(b0 == 0xF0 && b1 < 0x90) || (b0 == 0xF4 && b1 >= 0x90) || b0 > 0xF4)
					return false;
				i += 4;
			} else {
				return false;
			}
		}
		return true;
	}
} // namespace

int main() {
	using namespace OpenWifi;

	// 1. Metadata extraction (uncompressed Details)
	{
		ConfigureCommandMetadata Meta;
		assert(ExtractConfigureMetadata(
			R"({"serial":"001122334455","uuid":1795779001,"when":0,"config":{"uuid":1795779001,"radios":[]}})",
			Meta));
		assert(Meta.HasValidUUID);
		assert(Meta.ConfigurationUUID == 1795779001ULL);
		assert(Meta.Config != nullptr);

		ConfigureCommandMetadata MissingUuid;
		assert(!ExtractConfigureMetadata(R"({"compress_64":"abc","compress_sz":123})", MissingUuid));
		assert(!ExtractConfigureMetadata(R"({"uuid":0})", MissingUuid));
		assert(!ExtractConfigureMetadata(R"({"uuid":"1795779001"})", MissingUuid));
		assert(!ExtractConfigureMetadata("not-json", MissingUuid));
	}

	// 2. Lossless > INT64_MAX uint64 UUID validation & case/colon-normalized serial matching
	{
		const std::uint64_t HighUuid = 18446744073709551610ULL;
		auto Reply = ParseJson(
			R"({"jsonrpc":"2.0","id":7,"result":{"serial":"00:11:22:33:44:55","uuid":18446744073709551610,"status":{"error":0,"text":"Applied"}}})");
		ConfigureOutcomeDecision Decision;
		EvaluateConfigureReply("001122334455", HighUuid, Reply, false, Decision);
		assert(Decision.ValidEnvelopeAndIdentity);
		assert(Decision.HasExplicitError);
		assert(Decision.ExplicitErrorCode == 0);
		assert(Decision.CanonicalSuccess);
		assert(!Decision.ShouldRollbackDevices);
		assert(!Decision.ForceCommandFailed);
		assert(!Decision.KafkaErrorCode.has_value());
	}

	// 3. Error == 1 (partial apply with rejected items, stripping substitution, false vs true)
	{
		auto Reply = ParseJson(R"({
			"jsonrpc":"2.0",
			"id":8,
			"result":{
				"serial":"001122334455",
				"uuid":1002,
				"status":{
					"error":1,
					"text":"Applied with substitution",
					"rejected":[
						{"parameter":"radios[0].channel","reason":"unsupported channel","substitution":"36"},
						{"parameter":"wireless.ssid[0].psk=\"secret123\"","reason":"password=supersecret invalid"}
					]
				}
			}
		})");

		ConfigureOutcomeDecision DefaultDecision;
		EvaluateConfigureReply("001122334455", 1002, Reply, false, DefaultDecision);
		assert(DefaultDecision.ValidEnvelopeAndIdentity);
		assert(DefaultDecision.ExplicitErrorCode == 1);
		assert(!DefaultDecision.CanonicalSuccess);
		assert(!DefaultDecision.ShouldRollbackDevices);
		assert(!DefaultDecision.ForceCommandFailed);
		assert(DefaultDecision.KafkaErrorCode.has_value() && *DefaultDecision.KafkaErrorCode == 1);
		assert(DefaultDecision.Rejected.size() == 2);
		assert(DefaultDecision.Rejected[0].parameter == "radios[0].channel");
		assert(DefaultDecision.Rejected[0].reason == "unsupported channel");
		assert(DefaultDecision.Rejected[1].parameter == "[REDACTED_SENSITIVE_PARAMETER]");
		assert(DefaultDecision.Rejected[1].reason.find("supersecret") == std::string::npos);

		ConfigureOutcomeDecision WhitelistedDecision;
		EvaluateConfigureReply("001122334455", 1002, Reply, true, WhitelistedDecision);
		assert(WhitelistedDecision.ValidEnvelopeAndIdentity);
		assert(WhitelistedDecision.CanonicalSuccess);
		assert(!WhitelistedDecision.ShouldRollbackDevices);
		assert(WhitelistedDecision.KafkaErrorCode.has_value() &&
			   *WhitelistedDecision.KafkaErrorCode == 1);
		assert(WhitelistedDecision.Rejected.size() == 2);
	}

	// 4. Error == 2 and custom error == 4 both trigger rollback and failed Kafka outcome
	{
		for (int Code : {2, 4}) {
			auto Reply = ParseJson(
				"{\"result\":{\"serial\":\"001122334455\",\"uuid\":1003,\"status\":{\"error\":" +
				std::to_string(Code) + ",\"text\":\"Bad firewall policy\"}}}");
			ConfigureOutcomeDecision Decision;
			EvaluateConfigureReply("001122334455", 1003, Reply, false, Decision);
			assert(Decision.ValidEnvelopeAndIdentity);
			assert(Decision.ExplicitErrorCode == static_cast<std::uint64_t>(Code));
			assert(!Decision.CanonicalSuccess);
			assert(Decision.ShouldRollbackDevices);
			assert(!Decision.ForceCommandFailed);
			assert(Decision.KafkaErrorCode.has_value() && *Decision.KafkaErrorCode == Code);
			assert(Decision.SanitizedErrorText == "Bad firewall policy");
		}
	}

	// 5. Missing/malformed result, status, or status.error fail closed and trigger rollback
	{
		const char *BadPayloads[] = {
			R"({"id":1})",
			R"({"result":{"serial":"001122334455","uuid":1004}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{}}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{"error":null}}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{"error":"0"}}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{"error":false}}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{"error":-1}}})",
			R"({"result":{"serial":"001122334455","uuid":1004,"status":{"error":1.5}}})",
		};
		for (const char *JsonStr : BadPayloads) {
			ConfigureOutcomeDecision Decision;
			EvaluateConfigureReply("001122334455", 1004, ParseJson(JsonStr), false, Decision);
			assert(!Decision.ValidEnvelopeAndIdentity);
			assert(!Decision.CanonicalSuccess);
			assert(Decision.ShouldRollbackDevices);
			assert(Decision.ForceCommandFailed);
			assert(Decision.KafkaErrorCode.has_value() && *Decision.KafkaErrorCode == -1);
			assert(!Decision.SanitizedErrorText.empty());
		}
	}

	// 6. Identity mismatches (serial / uuid) ALWAYS report errorCode=-1 (F9)
	{
		const char *MismatchPayloads[] = {
			R"({"result":{"serial":"001122334455","uuid":1001,"status":{"error":0}}})",
			R"({"result":{"serial":"aabbccddeeff","uuid":1002,"status":{"error":0}}})",
			R"({"result":{"serial":"001122334455","uuid":1001,"status":{"error":2,"text":"Foreign reject"}}})",
			R"({"result":{"serial":"aabbccddeeff","uuid":1002,"status":{"error":4,"text":"Foreign error"}}})",
			R"({"result":{"serial":"001122334455","uuid":0,"status":{"error":0}}})",
			R"({"result":{"serial":"001122334455","uuid":"1002","status":{"error":0}}})",
			R"({"result":{"serial":"001122334455","status":{"error":0}}})",
			R"({"result":{"uuid":1002,"status":{"error":0}}})",
		};
		for (const char *JsonStr : MismatchPayloads) {
			ConfigureOutcomeDecision Decision;
			EvaluateConfigureReply("001122334455", 1002, ParseJson(JsonStr), false, Decision);
			assert(!Decision.ValidEnvelopeAndIdentity);
			assert(!Decision.CanonicalSuccess);
			assert(Decision.ShouldRollbackDevices);
			assert(Decision.ForceCommandFailed);
			assert(Decision.KafkaErrorCode.has_value() && *Decision.KafkaErrorCode == -1);
			assert(Decision.SanitizedErrorText.find("Confirmation mismatch") != std::string::npos);
		}
	}

	// 7. Top-level JSON-RPC error preserves signed code and sanitized message (F7)
	{
		auto RpcErr = ParseJson(
			R"({"jsonrpc":"2.0","id":9,"error":{"code":-32602,"message":"Invalid params: secret=mysecret"}})");
		ConfigureOutcomeDecision Decision;
		EvaluateConfigureReply("001122334455", 1005, RpcErr, false, Decision);
		assert(!Decision.ValidEnvelopeAndIdentity);
		assert(!Decision.HasExplicitError);
		assert(!Decision.CanonicalSuccess);
		assert(Decision.ShouldRollbackDevices);
		assert(Decision.ForceCommandFailed);
		assert(Decision.KafkaErrorCode.has_value() && *Decision.KafkaErrorCode == -32602);
		assert(Decision.SanitizedErrorText.find("mysecret") == std::string::npos);
		assert(Decision.SanitizedErrorText.find("Invalid params") != std::string::npos);

		auto MalformedRpcErr = ParseJson(
			R"({"jsonrpc":"2.0","id":10,"error":{"code":"bad","message":""}})");
		ConfigureOutcomeDecision BadDecision;
		EvaluateConfigureReply("001122334455", 1005, MalformedRpcErr, false, BadDecision);
		assert(BadDecision.ForceCommandFailed);
		assert(BadDecision.KafkaErrorCode.has_value() && *BadDecision.KafkaErrorCode == -1);
		assert(BadDecision.SanitizedErrorText == "JSON-RPC error from device");
	}

	// 8. Secret redaction in errorText
	{
		const std::string Redacted = SanitizeConfigureMessageText(
			"Invalid radius secret: radius_secret=topsecret123, passphrase=\"my wifi pass\", "
			"key=sample_key, token=sample_tok, /encryption/key: sample_enc, monkey=safe\nnext");
		assert(Redacted.find("topsecret123") == std::string::npos);
		assert(Redacted.find("my wifi pass") == std::string::npos);
		assert(Redacted.find("sample_key") == std::string::npos);
		assert(Redacted.find("sample_tok") == std::string::npos);
		assert(Redacted.find("sample_enc") == std::string::npos);
		assert(Redacted.find("monkey=safe") != std::string::npos);
		assert(Redacted.find('\n') == std::string::npos);

		const std::string PemRedacted =
			SanitizeConfigureMessageText("-----BEGIN RSA PRIVATE KEY-----\nMIIEow...");
		assert(PemRedacted == "[REDACTED]");
	}

	// 9. F17: UTF-8-safe truncation at 256-byte and 512-byte boundaries
	{
		const std::string EAcute = "\xC3\xA9";   // 2 bytes
		const std::string Rupee = "\xE2\x82\xB9"; // 3 bytes
		const std::string Emoji = "\xF0\x9F\x98\x80"; // 4 bytes

		// Shorter than limit -> intact
		assert(SanitizeConfigureMessageText("ok " + Rupee, 512) == "ok " + Rupee);

		// 512-byte exact fits
		const std::string Exact2 = std::string(510, 'a') + EAcute;
		assert(SanitizeConfigureMessageText(Exact2, 512).size() == 512);
		assert(SanitizeConfigureMessageText(Exact2, 512) == Exact2);

		const std::string Exact3 = std::string(509, 'a') + Rupee;
		assert(SanitizeConfigureMessageText(Exact3, 512).size() == 512);
		assert(SanitizeConfigureMessageText(Exact3, 512) == Exact3);

		const std::string Exact4 = std::string(508, 'a') + Emoji;
		assert(SanitizeConfigureMessageText(Exact4, 512).size() == 512);
		assert(SanitizeConfigureMessageText(Exact4, 512) == Exact4);

		// Every cut inside 2-, 3-, and 4-byte characters at 512
		assert(SanitizeConfigureMessageText(std::string(511, 'a') + EAcute, 512) ==
			   std::string(511, 'a'));
		assert(SanitizeConfigureMessageText(std::string(510, 'a') + Rupee, 512) ==
			   std::string(510, 'a'));
		assert(SanitizeConfigureMessageText(std::string(511, 'a') + Rupee, 512) ==
			   std::string(511, 'a'));
		for (std::size_t pad : {509U, 510U, 511U}) {
			auto Out = SanitizeConfigureMessageText(std::string(pad, 'a') + Emoji, 512);
			assert(Out == std::string(pad, 'a'));
			assert(IsValidUtf8(Out));
		}

		// 256-byte limit for parameter/reason
		assert(SanitizeConfigureMessageText(std::string(254, 'b') + EAcute, 256).size() == 256);
		assert(SanitizeConfigureMessageText(std::string(255, 'b') + Rupee, 256) ==
			   std::string(255, 'b'));
		assert(SanitizeConfigureMessageText(std::string(253, 'b') + Emoji, 256) ==
			   std::string(253, 'b'));

		// Parameter + reason + multiple rejected items + status.text aggregation
		Poco::JSON::Object::Ptr Reply(new Poco::JSON::Object);
		Poco::JSON::Object::Ptr Result(new Poco::JSON::Object);
		Poco::JSON::Object::Ptr Status(new Poco::JSON::Object);
		Poco::JSON::Array::Ptr Rejected(new Poco::JSON::Array);
		for (int idx = 0; idx < 4; ++idx) {
			Poco::JSON::Object::Ptr Item(new Poco::JSON::Object);
			Item->set("parameter", std::string(255, 'p') + Rupee);
			Item->set("reason", std::string(254, 'r') + Emoji);
			Rejected->add(Item);
		}
		Status->set("error", 2);
		Status->set("text", std::string(100, 's') + Rupee);
		Status->set("rejected", Rejected);
		Result->set("serial", "001122334455");
		Result->set("uuid", 2001);
		Result->set("status", Status);
		Reply->set("result", Result);

		ConfigureOutcomeDecision Decision;
		EvaluateConfigureReply("001122334455", 2001, Reply, false, Decision);
		assert(Decision.Rejected.size() == 4);
		for (const auto &Item : Decision.Rejected) {
			assert(Item.parameter.size() <= 256 && IsValidUtf8(Item.parameter));
			assert(Item.reason.size() <= 256 && IsValidUtf8(Item.reason));
		}
		assert(Decision.SanitizedErrorText.size() <= 512);
		assert(IsValidUtf8(Decision.SanitizedErrorText));
	}

	std::cout << "configure_outcome_test passed all assertions" << std::endl;
	return 0;
}
