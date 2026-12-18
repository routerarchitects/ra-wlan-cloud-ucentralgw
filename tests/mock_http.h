/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */

#pragma once

#include <sstream>
#include <string>

#include "Poco/Net/HTTPServerParams.h"
#include "Poco/Net/HTTPServerRequest.h"
#include "Poco/Net/HTTPServerResponse.h"
#include "Poco/Net/SocketAddress.h"

namespace OpenWifi::Test {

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
		explicit MockHTTPServerRequest(Poco::Net::HTTPServerResponse &resp,
										   const std::string &body = {})
			: response_(resp), params_(new Poco::Net::HTTPServerParams), body_(body) {}

		std::istream &stream() override { return body_; }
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
		std::istringstream body_;
	};

} // namespace OpenWifi::Test
