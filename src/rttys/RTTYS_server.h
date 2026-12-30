/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
//
// Created by stephane bourque on 2021-11-23.
//

#pragma once

#include <shared_mutex>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>
#include <string>
#include <vector>

#include "Poco/Crypto/X509Certificate.h"
#include "Poco/Net/HTTPServer.h"
#include "Poco/Net/SocketAcceptor.h"
#include "Poco/Net/SocketReactor.h"
#include "Poco/Net/WebSocket.h"
#include "Poco/NotificationQueue.h"
#include "Poco/Timer.h"
#include <Poco/FIFOBuffer.h>

#include "framework/SubSystemServer.h"
#include "framework/utils.h"
#include <fmt/format.h>

using namespace std::chrono_literals;

namespace OpenWifi {

	constexpr uint RTTY_DEVICE_TOKEN_LENGTH = 32;
	constexpr std::size_t RTTY_SESSION_ID_LENGTH = 32;
	constexpr std::size_t RTTY_HDR_SIZE = 3;
	constexpr std::size_t RTTY_RECEIVE_BUFFER = 1024 << 10;

	class RTTYS_server;

	class RTTYS_server *RTTYS_server();

	class RTTYS_EndPoint {
	  public:
		RTTYS_EndPoint(const std::string &Id, const std::string &Token,
					   const std::string &SerialNumber, const std::string &UserName,
					   bool mTLS);

		~RTTYS_EndPoint();

		enum RTTY_MSG_TYPE {
			msgTypeRegister = 0,
			msgTypeLogin,
			msgTypeLogout,
			msgTypeTermData,
			msgTypeWinsize,
			msgTypeCmd,
			msgTypeHeartbeat,
			msgTypeFile,
			msgTypeHttp,
			msgTypeAck,
			msgTypeMax
		};

		[[nodiscard]] inline bool TooOld() {
			std::chrono::time_point<std::chrono::high_resolution_clock> now =
				std::chrono::high_resolution_clock::now();
			if (ClientDisconnected_ !=
					std::chrono::time_point<std::chrono::high_resolution_clock>{0s} &&
				(now - ClientDisconnected_) > 5s) {
				if (DeviceDisconnected_ ==
					std::chrono::time_point<std::chrono::high_resolution_clock>{0s}) {
					DeviceDisconnected_ = std::chrono::high_resolution_clock::now();
				}
				return true;
			}
			if (DeviceDisconnected_ !=
					std::chrono::time_point<std::chrono::high_resolution_clock>{0s} &&
				(now - DeviceDisconnected_) > 5s) {
				if (ClientDisconnected_ ==
					std::chrono::time_point<std::chrono::high_resolution_clock>{0s}) {
					ClientDisconnected_ = std::chrono::high_resolution_clock::now();
				}
				return true;
			}

			return false;
		}

		[[nodiscard]] inline const std::string &UserName() const { return UserName_; }
		[[nodiscard]] inline const std::string &SerialNumber() const { return SerialNumber_; }

		[[nodiscard]] inline auto TimeDeviceConnected() {
			if (DeviceDisconnected_ ==
				std::chrono::time_point<std::chrono::high_resolution_clock>{0s}) {
				DeviceDisconnected_ = std::chrono::high_resolution_clock::now();
			}
			return std::chrono::duration<double>{DeviceDisconnected_ - DeviceConnected_}.count();
		}

		[[nodiscard]] inline auto TimeClientConnected() {
			if (ClientDisconnected_ ==
				std::chrono::time_point<std::chrono::high_resolution_clock>{0s}) {
				ClientDisconnected_ = std::chrono::high_resolution_clock::now();
			}
			return std::chrono::duration<double>{ClientDisconnected_ - ClientConnected_}.count();
		}

		Poco::Net::SocketAddress device_address_;
		std::string Id_;
		std::string Token_;
		std::string SerialNumber_;
		std::string UserName_;
		bool DeviceIsAttached_ = false;
		poco_socket_t	Device_fd=-1;
		std::uint64_t TID_ = 0;
		std::unique_ptr<Poco::Net::WebSocket>		WSSocket_;
		unsigned char sid_=0;
		unsigned char small_buf_[64 + RTTY_SESSION_ID_LENGTH]{0};
		bool completed_ = false;
		bool mTLS_=false;
		Poco::Net::Socket							DeviceSocket_;
		std::chrono::time_point<std::chrono::high_resolution_clock> Created_{0s},
			DeviceDisconnected_{0s}, ClientDisconnected_{0s}, DeviceConnected_{0s},
			ClientConnected_{0s};
		std::uint64_t 	rx=0,tx=0;
	};

	class RTTYS_server : public SubSystemServer {
	  public:
		static auto instance() {
			static auto instance = new RTTYS_server;
			return instance;
		}

		struct SecureSocketPair {
			Poco::Net::StreamSocket							socket;
			std::unique_ptr<Poco::Crypto::X509Certificate>	cert;
			bool 											valid=false;
			std::string 									cid;
			std::string 									cn;
			std::unique_ptr<Poco::FIFOBuffer>				buffer;

			SecureSocketPair(Poco::Net::StreamSocket &S,
				 std::unique_ptr<Poco::Crypto::X509Certificate> Cert,
				 bool Valid,
				 const std::string & Cid,
				 const std::string & CN) :
					  socket(S),
					  cert(std::move(Cert)),
					  valid(Valid),
					  cid(Cid),
					  cn(CN)
			{
				buffer = std::make_unique<Poco::FIFOBuffer>(RTTY_RECEIVE_BUFFER);
			}
		};

		int Start() final;
		void Stop() final;

		inline auto UIAssets() { return RTTY_UIAssets_; }

		enum class EndPointResult { Created, Busy, SessionLimit };

		EndPointResult CreateEndPoint(const std::string &Id, const std::string &Token,
							const std::string &UserName, const std::string &SerialNumber,
							bool mTLS);

		void CreateWSClient(Poco::Net::HTTPServerRequest &request,
							Poco::Net::HTTPServerResponse &response, const std::string &Id);

		inline bool UseInternal() const { return Internal_; }

		bool ValidId(const std::string &Id);
		inline auto Uptime() const { return Utils::Now() - Started_; }
		inline bool IsCertOk() const { return IssuerCert_ != nullptr; }


	  private:
		void onTimer(Poco::Timer &timer);

		// Handshake workers own accepted device sockets until TLS completes.
		struct PendingHandshake {
			Poco::Net::StreamSocket socket;
			std::chrono::steady_clock::time_point deadline;
			Poco::Timespan originalSendTimeout;
		};
		static constexpr std::size_t HandshakeWorkerCount = 4;
		static constexpr std::size_t MaxPendingHandshakes = 32;
		static constexpr auto HandshakeTimeout = std::chrono::seconds(5);
		std::mutex HandshakeMutex_;
		std::condition_variable HandshakeReady_;
		std::deque<PendingHandshake> HandshakeQueue_;
		struct CompletedHandshake {
			Poco::Net::StreamSocket socket;
			std::unique_ptr<Poco::Crypto::X509Certificate> cert;
			bool valid;
			std::string cid;
			std::string cn;
		};
		std::deque<CompletedHandshake> CompletedHandshakes_;
		Poco::Net::Socket HandshakeSignalReader_;
		Poco::Net::Socket HandshakeSignalWriter_;
		void CloseHandshakeSignal();
		void onHandshakeReady(const Poco::AutoPtr<Poco::Net::ReadableNotification> &pNf);
		std::vector<std::thread> HandshakeWorkers_;
		std::atomic_bool HandshakeStopping_{true};
		void StartHandshakeWorkers();
		void StopHandshakeWorkers();
		void HandshakeWorker();
		void CompleteDeviceHandshake(PendingHandshake &pending);

		void onDeviceAccept(const Poco::AutoPtr<Poco::Net::ReadableNotification> &pNf);

		void onConnectedDeviceSocketReadable(const Poco::AutoPtr<Poco::Net::ReadableNotification> &pNf);
		void onConnectedDeviceSocketShutdown(const Poco::AutoPtr<Poco::Net::ShutdownNotification> &pNf);
		void onConnectedDeviceSocketError(const Poco::AutoPtr<Poco::Net::ErrorNotification> &pNf);

		void onConnectedDeviceTimeOut(const Poco::AutoPtr<Poco::Net::TimeoutNotification> &pNf);

		void onClientSocketReadable(const Poco::AutoPtr<Poco::Net::ReadableNotification> &pNf);
		void onClientSocketShutdown(const Poco::AutoPtr<Poco::Net::ShutdownNotification> &pNf);
		void onClientSocketError(const Poco::AutoPtr<Poco::Net::ErrorNotification> &pNf);

		void RemoveClientEventHandlers(Poco::Net::WebSocket &Socket);
		void RemoveConnectedDeviceEventHandlers(Poco::Net::StreamSocket &Socket);

		void RemoveDeviceEventHandlers(const Poco::Net::Socket &Socket);
		void AddDeviceEventHandlers(Poco::Net::Socket &Socket);

		bool ValidateCertificate(const std::string &ConnectionId,
								 const Poco::Crypto::X509Certificate &Certificate);

		void AddConnectedDeviceEventHandlers(std::shared_ptr<RTTYS_EndPoint> ep);
		void AddClientEventHandlers(Poco::Net::WebSocket &Socket,
									std::shared_ptr<RTTYS_EndPoint> EndPoint);



		std::map<std::string, std::shared_ptr<RTTYS_EndPoint>>::iterator EndConnection(std::shared_ptr<RTTYS_EndPoint> Connection, const char * func, std::uint64_t l);
		void EndConnection(const Poco::Net::Socket &Socket, const char * func, std::uint32_t Line);

		Poco::Net::SocketReactor &Reactor() { return Reactor_; }

		void SendData(std::shared_ptr<RTTYS_EndPoint> &Connection, const u_char *Buf, size_t len);
		void SendData(std::shared_ptr<RTTYS_EndPoint> &Connection, const std::string &s);

		// int SendBytes(int fd, const unsigned char *buffer, std::size_t len);
		int SendBytes(const std::shared_ptr<RTTYS_EndPoint> & Conn,const Poco::Net::Socket &Socket, const unsigned char *buffer, std::size_t len);

		std::shared_ptr<RTTYS_EndPoint> FindRegisteredEndPoint(const std::string &Id,
															  const std::string &Token);

		void AddNewSocket(Poco::Net::StreamSocket &S, std::unique_ptr<Poco::Crypto::X509Certificate> P, bool valid, const std::string &cid, const std::string &CN);
		void RemoveSocket(const Poco::Net::Socket &Socket);
		void LogStdException(const std::exception &E, const std::string & msg);

		bool do_msgTypeRegister(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeLogin(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeTermData(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len, std::uint8_t *buf, std::size_t &pos);
		bool do_msgTypeLogout(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeWinsize(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeCmd(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeHeartbeat(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeFile(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeHttp(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeAck(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);
		bool do_msgTypeMax(const Poco::Net::Socket &Socket, Poco::FIFOBuffer &buffer, std::size_t msg_len);

		void EmptyBuffer(int fd, const std::uint8_t *buffer, std::size_t len);
		bool WindowSize(std::shared_ptr<RTTYS_EndPoint> Conn, int cols, int rows);
		bool KeyStrokes(std::shared_ptr<RTTYS_EndPoint> Conn, const u_char *buf, size_t len);

		bool Login(const Poco::Net::Socket &Socket, std::shared_ptr<RTTYS_EndPoint> Conn);
		bool Logout(const Poco::Net::Socket &Socket, std::shared_ptr<RTTYS_EndPoint> Conn);

		std::string ReadString(unsigned char *Buffer, std::size_t BufferCurrentSize, std::size_t &BufferPos);
		std::string ReadString(Poco::FIFOBuffer &Buffer);
		bool SendToClient(Poco::Net::WebSocket &WebSocket, const u_char *Buf, int len);
		bool SendToClient(Poco::Net::WebSocket &WebSocket, const std::string &s);

		std::timed_mutex				ServerMutex_;
		Poco::Net::SocketReactor 	Reactor_;
		Poco::Thread 				ReactorThread_;
		std::string 				RTTY_UIAssets_;
		bool 						Internal_ = false;
		bool 						NoSecurity_ = false;
		volatile bool 				Running_ = false;

		std::unique_ptr<Poco::Net::HTTPServer> 					WebServer_;
		std::map<std::string, std::shared_ptr<RTTYS_EndPoint>> 	EndPoints_; //	id, endpoint
		std::map<int, std::shared_ptr<RTTYS_EndPoint>> 			Connected_; //	id, endpoint
		std::map<int, std::shared_ptr<RTTYS_EndPoint>> 			Clients_;
		std::map<int, std::unique_ptr<SecureSocketPair>>		Sockets_;
		std::vector<Poco::Crypto::X509Certificate>				ClientCasCerts_;
		std::unique_ptr<Poco::Crypto::X509Certificate>			IssuerCert_;

		Poco::Timer Timer_;
		std::unique_ptr<Poco::TimerCallback<RTTYS_server>> GCCallBack_;

		std::atomic_uint64_t TotalEndPoints_ = 0;
		std::chrono::duration<double, std::milli> TotalConnectedDeviceTime_{0ms},
			TotalConnectedClientTime_{0ms};

		std::atomic_uint64_t Started_ = Utils::Now();
		std::atomic_uint64_t MaxConcurrentSessions_ = 0;
		std::unique_ptr<Poco::Net::ServerSocket> 		ServerDeviceSocket_;
		std::unique_ptr<Poco::Net::SecureServerSocket> 	SecureServerDeviceSocket_;
		bool enforce_mTLS_ = false;

		static inline std::uint64_t CurrentTID_ = 0;

		explicit RTTYS_server() noexcept
			: SubSystemServer("RTTY_Server", "RTTY-SVR", "rtty.server") {}
	};

	inline class RTTYS_server *RTTYS_server() { return RTTYS_server::instance(); }

} // namespace OpenWifi
