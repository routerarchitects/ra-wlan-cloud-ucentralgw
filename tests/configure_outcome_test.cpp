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

	std::cout << "configure_outcome_test passed all assertions" << std::endl;
	return 0;
}
