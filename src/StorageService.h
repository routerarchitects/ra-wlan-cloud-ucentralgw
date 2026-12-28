/*
 * SPDX-License-Identifier: AGPL-3.0 OR LicenseRef-Commercial
 * Copyright (c) 2025 Infernet Systems Pvt Ltd
 * Portions copyright (c) Telecom Infra Project (TIP), BSD-3-Clause
 */
//
//	License type: BSD 3-Clause License
//	License copy: https://github.com/Telecominfraproject/wlan-cloud-ucentralgw/blob/master/LICENSE
//
//	Created by Stephane Bourque on 2021-03-04.
//	Arilia Wireless Inc.
//

#pragma once

#include <optional>
#include "CentralConfig.h"
#include "Poco/Net/IPAddress.h"
#include "RESTObjects//RESTAPI_GWobjects.h"
#include "framework/StorageClass.h"
#include "storage/storage_scripts.h"

namespace OpenWifi {

	class LockedDbSession {
	  public:
		explicit LockedDbSession();
		~LockedDbSession() = default;
		inline std::mutex &Mutex() { return *Mutex_; };
		inline Poco::Data::Session &Session() {
			if (!Session_->isConnected()) {
				Session_->reconnect();
			}
			return *Session_;
		};

	  private:
		std::shared_ptr<Poco::Data::Session> Session_;
		std::shared_ptr<std::mutex> Mutex_;
	};

	class Storage : public StorageClass {

	  public:
		enum class CommandExecutionType {
			COMMAND_PENDING,
			COMMAND_EXECUTED,
			COMMAND_COMPLETED,
			COMMAND_TIMEDOUT,
			COMMAND_FAILED,
			COMMAND_EXPIRED,
			COMMAND_EXECUTING,
			COMMAND_RETRYING
		};

		inline OpenWifi::ScriptDB &ScriptDB() { return *ScriptDB_; }

		inline std::string to_string(const CommandExecutionType &C) {
			switch (C) {
			case CommandExecutionType::COMMAND_PENDING:
				return "pending";
			case CommandExecutionType::COMMAND_EXECUTED:
				return "executed";
			case CommandExecutionType::COMMAND_COMPLETED:
				return "completed";
			case CommandExecutionType::COMMAND_TIMEDOUT:
				return "timedout";
			case CommandExecutionType::COMMAND_FAILED:
				return "failed";
			case CommandExecutionType::COMMAND_EXPIRED:
				return "expired";
			case CommandExecutionType::COMMAND_RETRYING:
				return "retrying";
			case CommandExecutionType::COMMAND_EXECUTING:
			default:
				return "executing";
			}
		}

		[[nodiscard]] inline std::string ComputeRange(uint64_t From, uint64_t HowMany) {
			if (dbType_ == sqlite) {
				return " LIMIT " + std::to_string(From) + ", " + std::to_string(HowMany) + " ";
			} else if (dbType_ == pgsql) {
				return " LIMIT " + std::to_string(HowMany) + " OFFSET " + std::to_string(From) +
					   " ";
			} else if (dbType_ == mysql) {
				return " LIMIT " + std::to_string(HowMany) + " OFFSET " + std::to_string(From) +
					   " ";
			}
			return " LIMIT " + std::to_string(HowMany) + " OFFSET " + std::to_string(From) + " ";
		}

		inline std::string ConvertParams(const std::string &S) const {
			std::string R;
			R.reserve(S.size() * 2 + 1);
			if (dbType_ == pgsql) {
				auto Idx = 1;
				for (auto const &i : S) {
					if (i == '?') {
						R += '$';
						R.append(std::to_string(Idx++));
					} else {
						R += i;
					}
				}
			} else {
				R = S;
			}
			return R;
		}

		static auto instance() {
			static auto instance_ = new Storage;
			return instance_;
		}

		// typedef std::map<std::string,std::string>	DeviceCapabilitiesCache;

		bool AddLog(LockedDbSession &Session, const GWObjects::DeviceLog &Log);
		bool AddStatisticsData(Poco::Data::Session &Session, const GWObjects::Statistics &Stats);
		bool AddStatisticsData(const GWObjects::Statistics &Stats);
		bool GetStatisticsData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
							   uint64_t Offset, uint64_t HowMany,
							   std::vector<GWObjects::Statistics> &Stats);
		bool GetNumberOfStatisticsDataRecords(std::string &SerialNumber, uint64_t FromDate,
											  uint64_t ToDate, std::uint64_t &Count);
		bool DeleteStatisticsData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate);
		bool GetNewestStatisticsData(std::string &SerialNumber, uint64_t HowMany,
									 std::vector<GWObjects::Statistics> &Stats);

		bool AddHealthCheckData(const GWObjects::HealthCheck &Check);
		bool AddHealthCheckData(LockedDbSession &Session, const GWObjects::HealthCheck &Check);
		bool GetHealthCheckData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
								uint64_t Offset, uint64_t HowMany,
								std::vector<GWObjects::HealthCheck> &Checks);
		bool DeleteHealthCheckData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate);
		bool GetNewestHealthCheckData(std::string &SerialNumber, uint64_t HowMany,
									  std::vector<GWObjects::HealthCheck> &Checks);

		bool UpdateDeviceConfiguration(std::string &SerialNumber, std::string &Configuration,
									   uint64_t &NewUUID);
		bool SetPendingDeviceConfiguration(std::string &SerialNumber, std::string &Configuration,
										   uint64_t &NewUUID);

		bool QueueConfigureCommand(GWObjects::CommandDetails &Command, const std::string &Configuration,
								   Poco::JSON::Object &Params);
		bool StartConfigureDispatch(std::string &CommandUUID);
		void MarkConfigureSent(std::string &CommandUUID);
		void ResolveConfigureAcknowledgement(const std::string &SerialNumber, const std::string &CommandUUID,
											std::uint64_t TargetUUID, bool Applied, bool ReportedSerial);
		// Runs inside the automatic reconciliation transaction. Returns true when dispatch may proceed.
		bool ReconcilePendingConfiguration(Poco::Data::Session &Session, GWObjects::Device &Device,
										   std::uint64_t ReportedUUID, std::uint64_t Timeout);

		bool RollbackDeviceConfigurationChange(std::string &SerialNumber);
		bool CompleteDeviceConfigurationChange(Poco::Data::Session &Session,
											   std::string &SerialNumber);
		bool CompleteDeviceConfigurationChange(std::string &SerialNumber);
		bool ClearPendingAutomaticConfiguration(Poco::Data::Session &Session, GWObjects::Device &Expected);
		// Stages both writes in the caller's transaction.
		bool SaveAutomaticConfigure(Poco::Data::Session &Session, GWObjects::Device &Expected,
									std::uint64_t TargetUUID, std::string &Configuration,
									GWObjects::CommandDetails &Command);
		bool CreateDevice(LockedDbSession &Session, GWObjects::Device &);
		bool CreateDevice(GWObjects::Device &);
		bool CreateDefaultDevice(Poco::Data::Session &Session, std::string &SerialNumber,
								 const Config::Capabilities &Caps, std::string &Firmware,
								 const Poco::Net::IPAddress &IPAddress, bool simulated,
								 uint64_t infraGroupId, const std::string &ipAddress,
								 const std::string &reportedCountry = "");
		bool CreateDevice(Poco::Data::Session &Sess, GWObjects::Device &DeviceDetails);

		bool GetDevice(LockedDbSession &Session, const std::string &SerialNumber,
					   GWObjects::Device &);
		bool GetDevice(Poco::Data::Session &Session, const std::string &SerialNumber,
					   GWObjects::Device &DeviceDetails);
		bool GetDevice(const std::string &SerialNumber, GWObjects::Device &);
		bool GetDevices(uint64_t From, uint64_t HowMany, std::vector<GWObjects::Device> &Devices,
						const std::string &orderBy = "", const std::string &platform = "",
						bool includeProvisioned = true, const std::string &after = "",
						std::optional<uint64_t> modifiedAfter = std::nullopt);
		//		bool GetDevices(uint64_t From, uint64_t HowMany, const std::string & Select,
		// std::vector<GWObjects::Device> &Devices, const std::string & orderBy="");
		bool DeleteDevice(std::string &SerialNumber);
		bool DeleteDevices(std::string &SerialPattern, bool SimulatedOnly);
		bool DeleteDevices(std::uint64_t OlderContact, bool SimulatedOnly);
		std::string GetPlatform(const std::string &SerialNumber);

		bool UpdateDevice(GWObjects::Device &);
		bool UpdateDevice(LockedDbSession &Session, GWObjects::Device &);
		bool UpdateDevice(Poco::Data::Session &Sess, GWObjects::Device &NewDeviceDetails);
		bool DeviceExists(std::string &SerialNumber);
		bool SetConnectInfo(std::string &SerialNumber, std::string &Firmware);
		bool GetDeviceCount(uint64_t &Count, const std::string &platform = "",
							bool includeProvisioned = true, const std::string &after = "",
							std::optional<uint64_t> modifiedAfter = std::nullopt);
		bool GetDeviceSerialNumbers(uint64_t From, uint64_t HowMany,
									std::vector<std::string> &SerialNumbers,
									const std::string &orderBy = "",
									const std::string &platform = "",
									bool includeProvisioned = true,
									const std::string &after = "",
									std::optional<uint64_t> modifiedAfter = std::nullopt);
		bool GetDeviceFWUpdatePolicy(std::string &SerialNumber, std::string &Policy);
		bool SetDevicePassword(LockedDbSession &Session, std::string &SerialNumber,
							   std::string &Password);
		bool UpdateSerialNumberCache();
		static void GetDeviceDbFieldList(Types::StringVec &Fields);

		bool ExistingConfiguration(std::string &SerialNumber, uint64_t CurrentConfig,
								   std::string &NewConfig, uint64_t &);

		bool UpdateDeviceCapabilities(std::string &SerialNumber,
									  const Config::Capabilities &Capabilities);
		bool UpdateDeviceCapabilities(Poco::Data::Session &Session, std::string &SerialNumber,
									  const Config::Capabilities &Capabilities);
		bool GetDeviceCapabilities(std::string &SerialNumber, GWObjects::Capabilities &);
		bool DeleteDeviceCapabilities(std::string &SerialNumber);
		bool CreateDeviceCapabilities(Poco::Data::Session &Session, std::string &SerialNumber,
									  const Config::Capabilities &Capabilities);
		bool InitCapabilitiesCache();

		bool GetLogData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
						uint64_t Offset, uint64_t HowMany, std::vector<GWObjects::DeviceLog> &Stats,
						uint64_t Type);
		bool DeleteLogData(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
						   uint64_t Type);
		bool GetNewestLogData(std::string &SerialNumber, uint64_t HowMany,
							  std::vector<GWObjects::DeviceLog> &Stats, uint64_t Type);

		bool CreateDefaultConfiguration(std::string &name,
										GWObjects::DefaultConfiguration &DefConfig);
		bool DeleteDefaultConfiguration(std::string &name);
		bool UpdateDefaultConfiguration(std::string &name,
										GWObjects::DefaultConfiguration &DefConfig);
		bool GetDefaultConfiguration(std::string &name, GWObjects::DefaultConfiguration &DefConfig);
		bool GetDefaultConfigurations(uint64_t From, uint64_t HowMany,
									  std::vector<GWObjects::DefaultConfiguration> &Devices);
		bool FindDefaultConfigurationForModel(const std::string &Model, const std::string &Platform,
											  GWObjects::DefaultConfiguration &DefConfig);
		uint64_t GetDefaultConfigurationsCount();
		bool DefaultConfigurationAlreadyExists(std::string &Name);

		bool UpdateDefaultFirmware(GWObjects::DefaultFirmware &DefFirmware);
		bool CreateDefaultFirmware(GWObjects::DefaultFirmware &DefConfig);
		bool DeleteDefaultFirmware(std::string &name);
		bool GetDefaultFirmware(std::string &name, GWObjects::DefaultFirmware &DefConfig);
		bool GetDefaultFirmwares(uint64_t From, uint64_t HowMany,
								 std::vector<GWObjects::DefaultFirmware> &Devices);
		bool FindDefaultFirmwareForModel(const std::string &Model,
										 GWObjects::DefaultFirmware &DefConfig);
		uint64_t GetDefaultFirmwaresCount();
		bool DefaultFirmwareAlreadyExists(std::string &Name);

		bool AddCommand(std::string &SerialNumber, GWObjects::CommandDetails &Command,
						CommandExecutionType Type, bool ConfirmedDispatch = false);
		bool GetUnresolvedUpgradeUUID(const std::string &SerialNumber, bool OnlineOnly, std::string &UUID);
		bool GetCommands(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
						 uint64_t Offset, uint64_t HowMany,
						 std::vector<GWObjects::CommandDetails> &Commands);
		bool DeleteCommands(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate);
		bool GetNonExecutedCommands(uint64_t Offset, uint64_t HowMany,
									std::vector<GWObjects::CommandDetails> &Commands);
		bool UpdateCommand(std::string &UUID, GWObjects::CommandDetails &Command);
		bool GetCommand(const std::string &UUID, GWObjects::CommandDetails &Command);
		enum class CommandDeletion { Deleted, Protected, Failed };
		CommandDeletion DeleteCommand(const GWObjects::CommandDetails &Command);
		bool GetReadyToExecuteCommands(uint64_t Offset, uint64_t HowMany,
									   std::vector<GWObjects::CommandDetails> &Commands);
		bool CommandExecuted(std::string &UUID);
		bool SetCommandLastTry(std::string &UUID);
		bool CommandCompleted(std::string &UUID, Poco::JSON::Object::Ptr ReturnVars,
							  const std::chrono::duration<double, std::milli> &execution_time,
							  bool FullCommand);
		bool CompleteConfigureRecord(const std::string &UUID, std::uint64_t CompletedAt,
									 std::uint64_t ErrorCode, const std::string &ErrorText,
									 const std::string &Results, const std::string &Status,
									 double ExecutionTimeMs, bool &Transitioned);
		bool AttachFileDataToCommand(const std::string &UUID, const std::stringstream &s,
									 const std::string &Type, const std::string &SerialNumber = "",
									 const std::string &Command = "", bool Deferred = false);
		bool CancelWaitFile(std::string &UUID, std::string &ErrorText);
		bool GetAttachedFileContent(std::string &UUID, const std::string &SerialNumber,
									std::string &FileContent, std::string &Type,
									int &WaitingForFile);
		bool RemoveAttachedFile(std::string &UUID);
		bool SetCommandResult(std::string &UUID, std::string &Result);
		bool GetNewestCommands(std::string &SerialNumber, uint64_t HowMany,
							   std::vector<GWObjects::CommandDetails> &Commands);
		bool SetCommandExecuted(std::string &CommandUUID);
		// Returns true only when the validated command was claimed for dispatch.
		bool PrepareUpgradeDispatch(GWObjects::CommandDetails &Command, bool ValidParameters);
		void RetryUpgradeDispatch(std::string &CommandUUID);
		bool SetCommandTimedOut(std::string &CommandUUID);
		bool SetCommandStatus(std::string &CommandUUID, std::uint64_t Error, const char *ErrorText);

		void RemovedExpiredCommands();
		void RemoveTimedOutCommands();

		bool RemoveOldCommands(std::string &SerialNumber, std::string &Command, std::string &UUID);

		bool AddBlackListDevices(std::vector<GWObjects::BlackListedDevice> &Devices);
		bool AddBlackListDevice(GWObjects::BlackListedDevice &Device);
		bool GetBlackListDevice(std::string &SerialNumber, GWObjects::BlackListedDevice &Device);
		bool DeleteBlackListDevice(std::string &SerialNumber);
		bool IsBlackListed(std::uint64_t SerialNumber, std::string &reason, std::string &author,
						   std::uint64_t &created);
		bool IsBlackListed(std::uint64_t SerialNumber);
		void PopulateBlackListed(std::vector<GWObjects::Device> &Devices);
		bool InitializeBlackListCache();
		bool GetBlackListDevices(uint64_t Offset, uint64_t HowMany,
								 std::vector<GWObjects::BlackListedDevice> &Devices);
		bool UpdateBlackListDevice(std::string &SerialNumber, GWObjects::BlackListedDevice &Device);
		uint64_t GetBlackListDeviceCount();

		bool DeleteSimulatedDevice(const std::string &SerialNumber);

		bool RemoveHealthChecksRecordsOlderThan(uint64_t Date);
		bool RemoveDeviceLogsRecordsOlderThan(uint64_t Date);
		bool RemoveStatisticsRecordsOlderThan(uint64_t Date);
		bool RemoveCommandListRecordsOlderThan(uint64_t Date);
		bool RemoveUploadedFilesRecordsOlderThan(uint64_t Date);

		bool MarkDeviceModified(Poco::Data::Session &Session, const std::string &SerialNumber);
		bool SetDeviceLastRecordedContact(LockedDbSession &Session, std::string &SerialNumber,
										  std::uint64_t lastRecordedContact);
		bool SetDeviceLastRecordedContact(std::string &SerialNumber,
										  std::uint64_t lastRecordedContact);
		bool SetDeviceLastRecordedContact(Poco::Data::Session &Session, std::string &SerialNumber,
										  std::uint64_t lastRecordedContact);
		bool UpdateExistingCommand(std::string &SerialNumber, GWObjects::CommandDetails &Command,
								   const GWObjects::CommandDetails &ExistingCmd, uint64_t Now);
		int Create_Tables();
		int Create_Statistics();
		int Create_Devices();
		int Create_Capabilities();
		int Create_HealthChecks();
		int Create_DeviceLogs();
		int Create_DefaultConfigs();
		int Create_CommandList();
		int Create_BlackList();
		int Create_FileUploads();
		int Create_DefaultFirmwares();

		bool AnalyzeCommands(Types::CountedMap &R);
		bool AnalyzeDevices(GWObjects::Dashboard &D);

		void FixDeviceTypeBug();

		int Start() override;
		void Stop() override;

		inline Poco::Data::Session StartSession() { return Pool_->get(); }

	  private:
		// Pending upgrades block online-only admission even before their scheduled send.
		inline static const std::string UnresolvedUpgrade =
			"Command='upgrade' AND Status IN ('pending', 'executed', 'retrying') AND Completed=0";
		// Only a never-claimed pending upgrade can be canceled or replaced by a legacy request.
		inline static const std::string UnresolvedUpgradeAttempt =
			UnresolvedUpgrade + " AND (Status<>'pending' OR Executed>0)";
		inline static const std::string CommandDeletionFilter =
			" AND NOT COALESCE((" + UnresolvedUpgradeAttempt + "), FALSE)";
		bool ReadCommandRecord(Poco::Data::Session &Session, const std::string &UUID,
							   GWObjects::CommandDetails &Command, bool LockRow = false);
		bool FinishPendingConfiguration(Poco::Data::Session &Session, GWObjects::Device &Device, bool Applied);
		void ClearQueuedConfigureOwner(Poco::Data::Session &Session, std::string &SerialNumber, std::string &UUID);

		void InsertCommandRecord(Poco::Data::Session &Session, const GWObjects::CommandDetails &Command);
		bool UpdateAutomaticConfiguration(Poco::Data::Session &Session, GWObjects::Device &Expected,
										  std::uint64_t TargetUUID, std::string &Configuration,
										  std::uint64_t PendingUUID);
		std::unique_ptr<OpenWifi::ScriptDB> ScriptDB_;
	};

	inline auto StorageService() { return Storage::instance(); }

	inline LockedDbSession::LockedDbSession() {
		Session_ = std::make_shared<Poco::Data::Session>(
			Poco::Data::Session(StorageService()->StartSession()));
		Mutex_ = std::make_shared<std::mutex>();
	}

} // namespace OpenWifi
