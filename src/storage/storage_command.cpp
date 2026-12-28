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

#include <fstream>
#include <map>

#include "Poco/Data/LOBStream.h"
#include "Poco/Data/RecordSet.h"
#include "Poco/Data/Transaction.h"
#include "Poco/JSON/Parser.h"
#include "Poco/File.h"

#include "AP_ServerProvider.h"
#include "CentralConfig.h"
#include "ConfigurationCache.h"
#include "ConfigureOutcomeEvaluator.h"
#include "CommandManager.h"
#include "Daemon.h"
#include "FileUploader.h"
#include "GWKafkaEvents.h"
#include "StorageService.h"
#include "framework/utils.h"
#include "framework/ow_constants.h"

namespace OpenWifi {

	const static std::string DB_Command_SelectFields{"UUID, "
													 "SerialNumber, "
													 "Command, "
													 "Status, "
													 "SubmittedBy, "
													 "Results, "
													 "Details, "
													 "ErrorText, "
													 "Submitted, "
													 "Executed, "
													 "Completed, "
													 "RunAt, "
													 "ErrorCode, "
													 "Custom, "
													 "WaitingForFile, "
													 "AttachDate, "
													 "AttachSize, "
													 "AttachType,"
													 "executionTime, "
													 "LastTry, "
													 "deferred "};

	const static std::string DB_Command_InsertValues{"?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?"};

	const static std::string PendingUpgradeDispatch =
		"Command='upgrade' AND Status IN ('pending', 'retrying') AND Completed=0";

	typedef Poco::Tuple<std::string, std::string, std::string, std::string, std::string,
						std::string, std::string, std::string, uint64_t, uint64_t, uint64_t,
						uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, std::string,
						double, uint64_t, bool>
		CommandDetailsRecordTuple;
	typedef std::vector<CommandDetailsRecordTuple> CommandDetailsRecordList;

	void ConvertCommandRecord(const CommandDetailsRecordTuple &R,
							  GWObjects::CommandDetails &Command) {
		Command.UUID = R.get<0>();
		Command.SerialNumber = R.get<1>();
		Command.Command = R.get<2>();
		Command.Status = R.get<3>();
		Command.SubmittedBy = R.get<4>();
		Command.Results = R.get<5>();
		Command.Details = R.get<6>();
		Command.ErrorText = R.get<7>();
		Command.Submitted = R.get<8>();
		Command.Executed = R.get<9>();
		Command.Completed = R.get<10>();
		Command.RunAt = R.get<11>();
		Command.ErrorCode = R.get<12>();
		Command.Custom = R.get<13>();
		Command.WaitingForFile = R.get<14>();
		Command.AttachDate = R.get<15>();
		Command.AttachSize = R.get<16>();
		Command.AttachType = R.get<17>();
		Command.executionTime = R.get<18>();
		Command.lastTry = R.get<19>();
		Command.deferred = R.get<20>();
	}

	void ConvertCommandRecord(const GWObjects::CommandDetails &Command,
							  CommandDetailsRecordTuple &R) {
		R.set<0>(Command.UUID);
		R.set<1>(Command.SerialNumber);
		R.set<2>(Command.Command);
		R.set<3>(Command.Status);
		R.set<4>(Command.SubmittedBy);
		R.set<5>(Command.Results);
		R.set<6>(Command.Details);
		R.set<7>(Command.ErrorText);
		R.set<8>(Command.Submitted);
		R.set<9>(Command.Executed);
		R.set<10>(Command.Completed);
		R.set<11>(Command.RunAt);
		R.set<12>(Command.ErrorCode);
		R.set<13>(Command.Custom);
		R.set<14>(Command.WaitingForFile);
		R.set<15>(Command.AttachDate);
		R.set<16>(Command.AttachSize);
		R.set<17>(Command.AttachType);
		R.set<18>(Command.executionTime);
		R.set<19>(Command.lastTry);
		R.set<20>(Command.deferred);
	}

	bool Storage::UpdateExistingCommand(std::string &SerialNumber,
										GWObjects::CommandDetails &Command,
										const GWObjects::CommandDetails &ExistingCmd,
										uint64_t Now) {

		Poco::Data::Session Sess = Pool_->get();
		Sess.begin();
		Poco::Data::Statement Update(Sess);

		std::string St{"UPDATE CommandList SET SerialNumber=?, Command=?, Status=?, SubmittedBy=?, "
					   "Results=?, Details=?, ErrorText=?, Submitted=?, Executed=?, Completed=?, "
					   "RunAt=?, ErrorCode=?, Custom=?, executionTime=?, LastTry=?, deferred=? "
					   "WHERE UUID=?"};

		uint64_t Sub = Command.Submitted ? Command.Submitted
										 : (ExistingCmd.Submitted ? ExistingCmd.Submitted : Now);

		uint64_t Exec = Command.Executed ? Command.Executed : ExistingCmd.Executed;

		uint64_t Comp = Command.Completed ? Command.Completed : ExistingCmd.Completed;

		Update << ConvertParams(St), Poco::Data::Keywords::use(SerialNumber),
			Poco::Data::Keywords::use(Command.Command), Poco::Data::Keywords::use(Command.Status),
			Poco::Data::Keywords::use(Command.SubmittedBy),
			Poco::Data::Keywords::use(Command.Results), Poco::Data::Keywords::use(Command.Details),
			Poco::Data::Keywords::use(Command.ErrorText), Poco::Data::Keywords::use(Sub),
			Poco::Data::Keywords::use(Exec), Poco::Data::Keywords::use(Comp),
			Poco::Data::Keywords::use(Command.RunAt), Poco::Data::Keywords::use(Command.ErrorCode),
			Poco::Data::Keywords::use(Command.Custom),
			Poco::Data::Keywords::use(Command.executionTime),
			Poco::Data::Keywords::use(Command.lastTry), Poco::Data::Keywords::use(Command.deferred),
			Poco::Data::Keywords::use(Command.UUID);

		Update.execute();
		Sess.commit();

		if (ExistingCmd.AttachSize > 0 || ExistingCmd.WaitingForFile == 0) {
			Command.WaitingForFile = ExistingCmd.WaitingForFile;
			Command.AttachDate = ExistingCmd.AttachDate;
			Command.AttachSize = ExistingCmd.AttachSize;
			Command.AttachType = ExistingCmd.AttachType;
		}

		return true;
	}

	bool Storage::RemoveOldCommands(std::string &SerialNumber, std::string &Command,
									std::string &UUID) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Delete(Sess);

			const auto St = "DELETE FROM CommandList WHERE SerialNumber=? AND Command=? "
							"AND Completed=0 AND UUID<>?" + CommandDeletionFilter;
			Delete << ConvertParams(St), Poco::Data::Keywords::use(SerialNumber),
				Poco::Data::Keywords::use(Command), Poco::Data::Keywords::use(UUID);
			Delete.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	void Storage::InsertCommandRecord(Poco::Data::Session &Session, const GWObjects::CommandDetails &Command) {
		Poco::Data::Statement Insert(Session);
		const std::string SQL = "INSERT INTO CommandList ( " + DB_Command_SelectFields +
								" ) VALUES( " + DB_Command_InsertValues + " )";
		CommandDetailsRecordTuple Record;
		ConvertCommandRecord(Command, Record);
		Insert << ConvertParams(SQL), Poco::Data::Keywords::use(Record);
		Insert.execute();
	}

	namespace {
		constexpr auto PendingConfigurationMatch =
			" WHERE SerialNumber=? AND COALESCE(pendingConfigurationCmd,'')=? "
			"AND COALESCE(pendingUUID,0)=? AND COALESCE(pendingConfiguration,'')=?";

		bool QueuedConfigure(const std::string &Command, const std::string &Status,
							 std::uint64_t Executed, std::uint64_t Completed) {
			return Command == uCentralProtocol::CONFIGURE && Status == "pending" && Executed == 0 && Completed == 0;
		}

		bool QueuedConfigure(const GWObjects::CommandDetails &Command) {
			return QueuedConfigure(Command.Command, Command.Status, Command.Executed, Command.Completed);
		}

		bool MatchesLegacyConfiguration(const GWObjects::CommandDetails &Command,
										const GWObjects::Device &Device) {
			try {
				Poco::JSON::Parser Parser;
				auto Params = Parser.parse(Command.Details).extract<Poco::JSON::Object::Ptr>();
				if (!Params || !Params->has(uCentralProtocol::UUID) ||
					Params->getValue<std::uint64_t>(uCentralProtocol::UUID) != Device.pendingUUID ||
					!Params->isObject(uCentralProtocol::CONFIG)) {
					return false;
				}
				std::ostringstream StoredConfig, CommandConfig;
				Poco::JSON::Stringifier::condense(Params->getObject(uCentralProtocol::CONFIG), CommandConfig);
				Parser.reset();
				Poco::JSON::Stringifier::condense(Parser.parse(Device.pendingConfiguration), StoredConfig);
				return StoredConfig.str() == CommandConfig.str();
			} catch (const Poco::Exception &) {
				return false;
			}
		}
	}

	bool Storage::QueueConfigureCommand(GWObjects::CommandDetails &Command, const std::string &Configuration,
										Poco::JSON::Object &Params) {
		try {
			auto Session = Pool_->get();
			Poco::Data::Transaction Transaction(Session);
			GWObjects::Device Device;
			if (!GetDevice(Session, Command.SerialNumber, Device)) {
				return false;
			}

			Command.Submitted = Utils::Now();
			Command.Status = to_string(CommandExecutionType::COMMAND_PENDING);
			auto TargetUUID = std::max({Command.Submitted, Device.UUID + 1, Device.pendingUUID + 1});
			auto Config = Config::Config(Configuration).to_json();
			Config->set(uCentralProtocol::UUID, TargetUUID);
			std::ostringstream Serialized;
			Poco::JSON::Stringifier::condense(Config, Serialized);
			auto PendingConfiguration = Serialized.str();

			Params.set(uCentralProtocol::SERIAL, Command.SerialNumber);
			Params.set(uCentralProtocol::UUID, TargetUUID);
			Params.set(uCentralProtocol::WHEN, Command.RunAt);
			Params.set(uCentralProtocol::CONFIG, Config);
			std::ostringstream Details;
			Params.stringify(Details);
			Command.Details = Details.str();

			// Supersede only unsent schedules. A failed replacement rolls back both changes.
			Poco::Data::Statement Supersede(Session);
			Supersede << ConvertParams("DELETE FROM CommandList WHERE SerialNumber=? AND Command='configure' "
									   "AND Status='pending' AND Executed=0 AND Completed=0"),
				Poco::Data::Keywords::use(Command.SerialNumber);
			Supersede.execute();

			Poco::Data::Statement Update(Session);
			auto SQL = std::string("UPDATE Devices SET pendingConfiguration=?, pendingConfigurationCmd=?, "
								   "pendingUUID=?, modified=?") + PendingConfigurationMatch +
					   " AND COALESCE(UUID,0)=?";
			Update << ConvertParams(SQL), Poco::Data::Keywords::use(PendingConfiguration),
				Poco::Data::Keywords::use(Command.UUID), Poco::Data::Keywords::use(TargetUUID),
				Poco::Data::Keywords::use(Command.Submitted), Poco::Data::Keywords::use(Device.SerialNumber),
				Poco::Data::Keywords::use(Device.pendingConfigurationCmd), Poco::Data::Keywords::use(Device.pendingUUID),
				Poco::Data::Keywords::use(Device.pendingConfiguration), Poco::Data::Keywords::use(Device.UUID);
			if (Update.execute() != 1) {
				return false;
			}
			InsertCommandRecord(Session, Command);
			Transaction.commit();
			SetCurrentConfigurationID(Command.SerialNumber, 0);
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	bool Storage::StartConfigureDispatch(std::string &CommandUUID) {
		try {
			auto Session = Pool_->get();
			Poco::Data::Transaction Transaction(Session);
			auto Now = Utils::Now();
			GWObjects::CommandDetails Command;
			GWObjects::Device Device;
			if (!ReadCommandRecord(Session, CommandUUID, Command, true) || !QueuedConfigure(Command) ||
				Command.RunAt > Now || !GetDevice(Session, Command.SerialNumber, Device)) {
				return false;
			}
			if (Device.pendingConfigurationCmd.empty() && !Device.pendingConfiguration.empty()) {
				if (!MatchesLegacyConfiguration(Command, Device)) {
					return false;
				}
				Poco::Data::Statement Adopt(Session);
				Adopt << ConvertParams(std::string("UPDATE Devices SET pendingConfigurationCmd=?") + PendingConfigurationMatch),
					Poco::Data::Keywords::use(CommandUUID), Poco::Data::Keywords::use(Device.SerialNumber),
					Poco::Data::Keywords::use(Device.pendingConfigurationCmd), Poco::Data::Keywords::use(Device.pendingUUID),
					Poco::Data::Keywords::use(Device.pendingConfiguration);
				if (Adopt.execute() != 1) {
					return false;
				}
			}

			// Keep the attempt timestamp even if the send outcome is unknown.
			Poco::Data::Statement Claim(Session);
			Claim << ConvertParams(
				"UPDATE CommandList SET Status='executing', Executed=? WHERE UUID=? AND Command='configure' "
				"AND Status='pending' AND Executed=0 AND Completed=0 AND RunAt<=? "
				"AND EXISTS (SELECT 1 FROM Devices WHERE Devices.SerialNumber=CommandList.SerialNumber "
				"AND COALESCE(pendingConfigurationCmd,'') IN ('', CommandList.UUID))"),
				Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(CommandUUID), Poco::Data::Keywords::use(Now);
			if (Claim.execute() != 1) {
				return false;
			}
			Transaction.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	void Storage::MarkConfigureSent(std::string &CommandUUID) {
		try {
			auto Session = Pool_->get();
			Session << ConvertParams("UPDATE CommandList SET Status='executed' WHERE UUID=? AND Status='executing'"),
				Poco::Data::Keywords::use(CommandUUID), Poco::Data::Keywords::now;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
	}

	bool Storage::FinishPendingConfiguration(Poco::Data::Session &Session, GWObjects::Device &Device, bool Applied) {
		auto Now = Utils::Now();
		Poco::Data::Statement Update(Session);
		std::string SQL = "UPDATE Devices SET pendingConfiguration='', pendingConfigurationCmd='', pendingUUID=0, modified=?";
		if (Applied) {
			SQL += ", Configuration=?, UUID=?, LastConfigurationChange=?";
		}
		Update << ConvertParams(SQL + PendingConfigurationMatch), Poco::Data::Keywords::use(Now);
		if (Applied) {
			Update, Poco::Data::Keywords::use(Device.pendingConfiguration),
				Poco::Data::Keywords::use(Device.pendingUUID), Poco::Data::Keywords::use(Now);
		}
		Update, Poco::Data::Keywords::use(Device.SerialNumber), Poco::Data::Keywords::use(Device.pendingConfigurationCmd),
			Poco::Data::Keywords::use(Device.pendingUUID), Poco::Data::Keywords::use(Device.pendingConfiguration);
		if (Update.execute() != 1) {
			return false;
		}
		if (Applied) {
			Device.UUID = Device.pendingUUID;
			Device.Configuration = Device.pendingConfiguration;
		}
		Device.pendingUUID = 0;
		Device.pendingConfiguration.clear();
		Device.pendingConfigurationCmd.clear();
		return true;
	}

	void Storage::ResolveConfigureAcknowledgement(const std::string &SerialNumber, const std::string &CommandUUID,
												  std::uint64_t TargetUUID, bool Applied, bool ReportedSerial) {
		try {
			auto Session = Pool_->get();
			Poco::Data::Transaction Transaction(Session);
			GWObjects::Device Device;
			if (!GetDevice(Session, SerialNumber, Device) || (TargetUUID && Device.pendingUUID != TargetUUID)) {
				return;
			}
			if (Device.pendingConfigurationCmd.empty() && Device.pendingConfiguration.empty()) {
				if (ReportedSerial && TargetUUID && ClearPendingAutomaticConfiguration(Session, Device)) {
					Transaction.commit();
					SetCurrentConfigurationID(SerialNumber, Device.UUID);
				}
				return;
			}
			if (Device.pendingConfigurationCmd == CommandUUID && !Device.pendingConfiguration.empty() &&
				FinishPendingConfiguration(Session, Device, Applied)) {
				Transaction.commit();
				SetCurrentConfigurationID(SerialNumber, Device.UUID);
			}
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
	}

	bool Storage::ReconcilePendingConfiguration(Poco::Data::Session &Session, GWObjects::Device &Device,
												std::uint64_t ReportedUUID, std::uint64_t Timeout) {
		GWObjects::CommandDetails Owner;
		bool Found = false;
		if (!Device.pendingConfigurationCmd.empty()) {
			Found = ReadCommandRecord(Session, Device.pendingConfigurationCmd, Owner);
			if (Found && (Owner.SerialNumber != Device.SerialNumber || Owner.Command != uCentralProtocol::CONFIGURE)) {
				return false;
			}
		} else {
			// Older records predate the owner UUID. Correlate them by device and configuration before cleanup.
			Poco::Data::Statement Select(Session);
			CommandDetailsRecordList Records;
			Select << ConvertParams("SELECT " + DB_Command_SelectFields +
									" FROM CommandList WHERE SerialNumber=? AND Command='configure' "
									"ORDER BY Submitted DESC, UUID DESC"),
				Poco::Data::Keywords::into(Records), Poco::Data::Keywords::use(Device.SerialNumber);
			Select.execute();
			for (const auto &Record : Records) {
				ConvertCommandRecord(Record, Owner);
				if (MatchesLegacyConfiguration(Owner, Device)) {
					Found = true;
					break;
				}
			}
		}

		if (Found && QueuedConfigure(Owner)) {
			return false;
		}
		if (Found && !Device.pendingConfigurationCmd.empty() && Owner.Status == "expired" && Owner.Executed == 0) {
			return FinishPendingConfiguration(Session, Device, false);
		}
		if (ReportedUUID == Device.pendingUUID && ReportedUUID != Device.UUID &&
			!Device.pendingConfiguration.empty()) {
			return FinishPendingConfiguration(Session, Device, true);
		}

		const auto Now = Utils::Now();
		if (Found && (Owner.Executed != 0 || !Device.pendingConfigurationCmd.empty())) {
			const auto Since = std::max(Owner.Executed, Owner.Submitted);
			return Since <= Now && Now - Since >= Timeout && FinishPendingConfiguration(Session, Device, false);
		}

		// Missing history is ambiguous. Persist the start of one recovery window, across reconnects and restarts.
		Owner = {};
		Owner.UUID = Device.pendingConfigurationCmd.empty() ? MicroServiceCreateUUID() : Device.pendingConfigurationCmd;
		Owner.SerialNumber = Device.SerialNumber;
		Owner.Command = uCentralProtocol::CONFIGURE;
		Owner.SubmittedBy = uCentralProtocol::SUBMITTED_BY_SYSTEM;
		Owner.Status = to_string(CommandExecutionType::COMMAND_EXECUTING);
		Owner.Submitted = Owner.Executed = Now;
		Owner.ErrorText = "Waiting for a device report after configuration history was lost";
		Poco::Data::Statement Update(Session);
		Update << ConvertParams(std::string("UPDATE Devices SET pendingConfigurationCmd=?") + PendingConfigurationMatch),
			Poco::Data::Keywords::use(Owner.UUID), Poco::Data::Keywords::use(Device.SerialNumber),
			Poco::Data::Keywords::use(Device.pendingConfigurationCmd), Poco::Data::Keywords::use(Device.pendingUUID),
			Poco::Data::Keywords::use(Device.pendingConfiguration);
		// A known owner already has the desired identifier. Avoid a no-op update on MySQL.
		if ((Owner.UUID == Device.pendingConfigurationCmd && dbType_ == mysql) || Update.execute() == 1) {
			InsertCommandRecord(Session, Owner);
		}
		return false;
	}

	bool Storage::SaveAutomaticConfigure(Poco::Data::Session &Session, GWObjects::Device &Expected,
										 std::uint64_t TargetUUID, std::string &Configuration,
										 GWObjects::CommandDetails &Command) {
		Command.Submitted = Command.Executed = Utils::Now();
		Command.Status = to_string(CommandExecutionType::COMMAND_EXECUTED);
		InsertCommandRecord(Session, Command);
		return UpdateAutomaticConfiguration(Session, Expected, TargetUUID, Configuration, TargetUUID);
	}

	bool Storage::AddCommand(std::string &SerialNumber, GWObjects::CommandDetails &Command,
							 CommandExecutionType Type, bool ConfirmedDispatch) {
		try {
			auto Now = Utils::Now();

			Command.Status = to_string(Type);

			if (!ConfirmedDispatch && (Type == CommandExecutionType::COMMAND_COMPLETED ||
				Type == CommandExecutionType::COMMAND_TIMEDOUT ||
				Type == CommandExecutionType::COMMAND_FAILED ||
				Type == CommandExecutionType::COMMAND_EXPIRED ||
				Type == CommandExecutionType::COMMAND_EXECUTED)) {
				Command.Executed = Now;
			}

			if (Type == CommandExecutionType::COMMAND_COMPLETED ||
				Type == CommandExecutionType::COMMAND_TIMEDOUT ||
				Type == CommandExecutionType::COMMAND_FAILED ||
				Type == CommandExecutionType::COMMAND_EXPIRED) {
				Command.Completed = Now;
			}

			GWObjects::CommandDetails ExistingCmd;

			bool Exists = GetCommand(Command.UUID, ExistingCmd);

			if (!ConfirmedDispatch) {
				RemoveOldCommands(SerialNumber, Command.Command, Command.UUID);
			}

			// true, if file response arrived first
			if (Exists) {
				return UpdateExistingCommand(SerialNumber, Command, ExistingCmd, Now);
			}

			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			try {
				InsertCommandRecord(Sess, Command);
				Sess.commit();
				return true;
			} catch (const Poco::Exception &E) {
				Sess.rollback();
				GWObjects::CommandDetails ConcurrentCmd;
				if (GetCommand(Command.UUID, ConcurrentCmd)) {
					return UpdateExistingCommand(SerialNumber, Command, ConcurrentCmd, Now);
				}
				throw;
			}

		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::GetUnresolvedUpgradeUUID(const std::string &SerialNumber, bool OnlineOnly, std::string &UUID) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select(Sess);
			const auto &Filter = OnlineOnly ? UnresolvedUpgrade : UnresolvedUpgradeAttempt;
			const auto Query = "SELECT UUID FROM CommandList WHERE SerialNumber=? AND " +
							   Filter + " ORDER BY Submitted ASC, UUID ASC";
			auto Serial = SerialNumber;
			UUID.clear();
			Select << ConvertParams(Query) + ComputeRange(0, 1), Poco::Data::Keywords::into(UUID),
				Poco::Data::Keywords::use(Serial);
			Select.execute();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	bool Storage::GetCommands(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate,
							  uint64_t Offset, uint64_t HowMany,
							  std::vector<GWObjects::CommandDetails> &Commands) {
		try {
			CommandDetailsRecordList Records;
			Poco::Data::Session Sess = Pool_->get();

			bool DatesIncluded = (FromDate != 0 || ToDate != 0);

			std::string Fields{"SELECT " + DB_Command_SelectFields + " FROM CommandList "};

			std::string IntroStatement = SerialNumber.empty()
											 ? Fields + std::string(DatesIncluded ? "WHERE " : "")
											 : Fields + "WHERE SerialNumber='" + SerialNumber +
												   "'" + std::string(DatesIncluded ? " AND " : "");

			std::string DateSelector;
			if (FromDate && ToDate) {
				DateSelector = " Submitted>=" + std::to_string(FromDate) +
							   " AND Submitted<=" + std::to_string(ToDate);
			} else if (FromDate) {
				DateSelector = " Submitted>=" + std::to_string(FromDate);
			} else if (ToDate) {
				DateSelector = " Submitted<=" + std::to_string(ToDate);
			}

			Poco::Data::Statement Select(Sess);

			std::string FullQuery = IntroStatement + DateSelector + " ORDER BY Submitted ASC " +
									ComputeRange(Offset, HowMany);

			Select << FullQuery, Poco::Data::Keywords::into(Records);
			Select.execute();
			for (const auto &i : Records) {
				GWObjects::CommandDetails R;
				ConvertCommandRecord(i, R);
				Commands.push_back(R);
			}
			Select.reset(Sess);

			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::DeleteCommands(std::string &SerialNumber, uint64_t FromDate, uint64_t ToDate) {
		try {
			auto Session = Pool_->get();
			Poco::Data::Transaction Transaction(Session);

			std::string Filters;
			if (!SerialNumber.empty()) {
				Filters += " AND SerialNumber=?";
			}
			if (FromDate) {
				Filters += " AND Submitted>=?";
			}
			if (ToDate) {
				Filters += " AND Submitted<=?";
			}
			const auto BindFilters = [&](Poco::Data::Statement &Statement) {
				if (!SerialNumber.empty()) {
					Statement, Poco::Data::Keywords::use(SerialNumber);
				}
				if (FromDate) {
					Statement, Poco::Data::Keywords::use(FromDate);
				}
				if (ToDate) {
					Statement, Poco::Data::Keywords::use(ToDate);
				}
			};

			// Let deletion compete directly with the upgrade claim in SQL. On SQLite this must
			// be the first statement so the transaction cannot hold a stale read snapshot.
			Poco::Data::Statement DeleteHistory(Session);
			DeleteHistory << ConvertParams("DELETE FROM CommandList WHERE COALESCE(Command,'')<>'configure'" +
										   Filters + CommandDeletionFilter);
			BindFilters(DeleteHistory);
			DeleteHistory.execute();

			using ConfigureRow = Poco::Tuple<std::string, std::string, std::string, uint64_t, uint64_t>;
			std::vector<ConfigureRow> Commands;
			auto SQL = "SELECT UUID, SerialNumber, Status, Executed, Completed FROM CommandList "
					   "WHERE Command='configure'" + Filters + " ORDER BY SerialNumber, Submitted, UUID";
			if (dbType_ != sqlite) {
				SQL += " FOR UPDATE";
			}

			Poco::Data::Statement Select(Session);
			Select << ConvertParams(SQL), Poco::Data::Keywords::into(Commands);
			BindFilters(Select);
			Select.execute();

			struct PendingOwner {
				std::string UUID;
				int HasPayload = 0;
			};
			std::map<std::string, PendingOwner> Owners;
			for (const auto &Command : Commands) {
				Owners.try_emplace(Command.get<1>());
			}

			// Lock command rows before device rows, in the same order as a scheduler claim.
			std::string OwnerSQL = "SELECT COALESCE(pendingConfigurationCmd,''), "
								   "CASE WHEN COALESCE(pendingConfiguration,'')<>'' THEN 1 ELSE 0 END "
								   "FROM Devices WHERE SerialNumber=?";
			if (dbType_ != sqlite) {
				OwnerSQL += " FOR UPDATE";
			}
			for (auto &[SerialNumberKey, Owner] : Owners) {
				auto Serial = SerialNumberKey;
				Poco::Data::Statement ReadOwner(Session);
				ReadOwner << ConvertParams(OwnerSQL), Poco::Data::Keywords::into(Owner.UUID),
					Poco::Data::Keywords::into(Owner.HasPayload), Poco::Data::Keywords::use(Serial);
				ReadOwner.execute();
			}

			std::vector<std::string> Deletable;
			Deletable.reserve(Commands.size());
			for (auto &Command : Commands) {
				auto &UUID = Command.get<0>();
				auto &Serial = Command.get<1>();
				const auto &Status = Command.get<2>();
				const auto Executed = Command.get<3>();
				const auto Completed = Command.get<4>();
				const auto &Owner = Owners.at(Serial);
				const bool OwnsPending = Owner.UUID == UUID;
				const bool Unsent = QueuedConfigure(uCentralProtocol::CONFIGURE, Status, Executed, Completed);
				const bool Terminal = Completed != 0 || (Status == "expired" && Executed == 0);
				if ((Owner.UUID.empty() && Owner.HasPayload) || (!Unsent && (OwnsPending || !Terminal))) {
					continue;
				}
				if (OwnsPending) {
					ClearQueuedConfigureOwner(Session, Serial, UUID);
				}
				Deletable.push_back(UUID);
			}

			// Delete only rows checked above, with a bounded number of bound UUIDs per statement.
			constexpr std::size_t BatchSize = 256;
			for (std::size_t Start = 0; Start < Deletable.size(); Start += BatchSize) {
				const auto End = std::min(Start + BatchSize, Deletable.size());
				std::string DeleteSQL = "DELETE FROM CommandList WHERE UUID IN (?";
				for (auto Index = Start + 1; Index < End; ++Index) {
					DeleteSQL += ",?";
				}
				DeleteSQL += ") AND Command='configure'";
				Poco::Data::Statement Delete(Session);
				Delete << ConvertParams(DeleteSQL);
				for (auto Index = Start; Index < End; ++Index) {
					Delete, Poco::Data::Keywords::use(Deletable[Index]);
				}
				if (Delete.execute() != End - Start) {
					return false;
				}
			}
			Transaction.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	bool Storage::GetNonExecutedCommands(uint64_t Offset, uint64_t HowMany,
										 std::vector<GWObjects::CommandDetails> &Commands) {
		try {
			CommandDetailsRecordList Records;

			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select(Sess);
			bool Done = false;

			while (Commands.size() < HowMany && !Done) {
				std::string st{"SELECT " + DB_Command_SelectFields +
							   " FROM CommandList ORDER BY UUID ASC WHERE Executed=0"};
				Select << ConvertParams(st) + ComputeRange(Offset, HowMany),
					Poco::Data::Keywords::into(Records);
				Select.execute();

				for (const auto &i : Records) {
					Offset++;
					GWObjects::CommandDetails R;
					ConvertCommandRecord(i, R);
					if (GetAPServer()->Connected(Utils::SerialNumberToInt(R.SerialNumber)))
						Commands.push_back(R);
				}

				//	If we could not return enough commands, we are done.
				if (Records.size() < HowMany)
					Done = true;
			}
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::UpdateCommand(std::string &UUID, GWObjects::CommandDetails &Command) {

		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			std::string St{"UPDATE CommandList SET Status=?,  Executed=?,  Completed=?,  "
						   "Results=?,  ErrorText=?,  ErrorCode=?  WHERE UUID=?"};

			Update << ConvertParams(St), Poco::Data::Keywords::use(Command.Status),
				Poco::Data::Keywords::use(Command.Executed),
				Poco::Data::Keywords::use(Command.Completed),
				Poco::Data::Keywords::use(Command.Results),
				Poco::Data::Keywords::use(Command.ErrorText),
				Poco::Data::Keywords::use(Command.ErrorCode), Poco::Data::Keywords::use(UUID);

			Update.execute();
			Sess.commit();
			return true;

		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::PrepareUpgradeDispatch(GWObjects::CommandDetails &Command, bool ValidParameters) {
		try {
			auto Session = Pool_->get();
			auto Now = Utils::Now();
			auto RetryBefore = Now - CommandManager()->CommandRetry();
			// Both outcomes apply only to the exact queued parameters we just validated.
			const std::string Changes = ValidParameters
				? "Executed=?"
				: "Completed=?, Status='failed', ErrorCode=?, ErrorText='Invalid stored upgrade parameters: "
				  "expected a JSON object with a matching serial and a valid firmware URI.'";
			auto ErrorCode = RESTAPI::Errors::MissingOrInvalidParameters.err_num;
			Poco::Data::Statement Update(Session);
			Update << ConvertParams("UPDATE CommandList SET " + Changes + " WHERE UUID=? AND SerialNumber=? AND " +
									PendingUpgradeDispatch + " AND Executed=0 AND Status=? AND COALESCE(Details,'')=? "
									"AND RunAt=? AND LastTry=? AND RunAt<=? AND (LastTry=0 OR LastTry<?)"),
				Poco::Data::Keywords::use(Now);
			if (!ValidParameters) {
				Update, Poco::Data::Keywords::use(ErrorCode);
			}
			Update, Poco::Data::Keywords::use(Command.UUID), Poco::Data::Keywords::use(Command.SerialNumber),
				Poco::Data::Keywords::use(Command.Status), Poco::Data::Keywords::use(Command.Details),
				Poco::Data::Keywords::use(Command.RunAt), Poco::Data::Keywords::use(Command.lastTry),
				Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(RetryBefore);
			return Update.execute() == 1 && ValidParameters;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	void Storage::RetryUpgradeDispatch(std::string &CommandUUID) {
		try {
			auto Session = Pool_->get();
			auto Now = Utils::Now();
			Session << ConvertParams("UPDATE CommandList SET Status='retrying', Executed=0, LastTry=? WHERE UUID=? AND " +
									 PendingUpgradeDispatch + " AND Executed>0"),
				Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(CommandUUID),
				Poco::Data::Keywords::now;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
	}

	bool Storage::SetCommandExecuted(std::string &CommandUUID) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			auto Now = Utils::Now();
			auto Status = to_string(Storage::CommandExecutionType::COMMAND_EXECUTED);

			const auto St =
				"UPDATE CommandList SET Executed=CASE WHEN Command='upgrade' THEN Executed ELSE ? END, "
				"Status=? WHERE UUID=? AND (Command<>'upgrade' OR (" + PendingUpgradeDispatch + " AND Executed>0))";

			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(Status), Poco::Data::Keywords::use(CommandUUID);
			Update.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	namespace {
		constexpr std::uint64_t kConfigureTimeoutBatchSize = 100;

		struct PendingConfigureTimeoutEvent {
			std::string SerialNumber;
			std::string CommandUUID;
			std::uint64_t ConfigurationUUID = 0;
		};

		void EmitPendingConfigureTimeouts(const std::vector<PendingConfigureTimeoutEvent> &Events,
										  std::uint64_t Timestamp) {
			for (const auto &Event : Events) {
				EmitConfigureTimeoutKafkaEvent(Event.SerialNumber, Timestamp, Event.CommandUUID,
											   Event.ConfigurationUUID);
			}
		}
	} // namespace

	bool Storage::CompleteConfigureRecord(const std::string &UUID, std::uint64_t CompletedAt,
										  std::uint64_t ErrorCode, const std::string &ErrorText,
										  const std::string &Results, const std::string &Status,
										  double ExecutionTimeMs, bool &Transitioned) {
		Transitioned = false;
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Transaction Transaction(Sess);
			Poco::Data::Statement Update(Sess);

			std::string Key = UUID;
			std::string ErrText = ErrorText;
			std::string Res = Results;
			std::string St = Status;
			std::string SQL{
				"UPDATE CommandList SET Completed=?, ErrorCode=?, ErrorText=?, Results=?, "
				"Status=?, executionTime=? WHERE UUID=? AND Command='configure' AND Completed=0 "
				"AND Status IN ('pending','executing','executed')"};

			Update << ConvertParams(SQL), Poco::Data::Keywords::use(CompletedAt),
				Poco::Data::Keywords::use(ErrorCode), Poco::Data::Keywords::use(ErrText),
				Poco::Data::Keywords::use(Res), Poco::Data::Keywords::use(St),
				Poco::Data::Keywords::use(ExecutionTimeMs), Poco::Data::Keywords::use(Key);
			Transitioned = (Update.execute() == 1);
			Transaction.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	void Storage::RemovedExpiredCommands() {
		std::vector<PendingConfigureTimeoutEvent> TimeoutEvents;
		std::uint64_t Now = 0;
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Transaction Transaction(Sess);
			Poco::Data::Statement Update(Sess);

			Now = Utils::Now();
			auto Window = Now - CommandManager()->CommandTimeout();
			auto Status = to_string(Storage::CommandExecutionType::COMMAND_EXPIRED);

			using CandidateTuple = Poco::Tuple<std::string, std::string, std::string>;
			std::vector<CandidateTuple> Candidates;
			Poco::Data::Statement SelectExpired(Sess);
			SelectExpired << ConvertParams(
								 "SELECT UUID, SerialNumber, Details FROM CommandList "
								 "WHERE Command='configure' AND Status='pending' AND Submitted<? "
								 "AND Executed=0 AND Completed=0 ORDER BY Submitted ASC " +
								 ComputeRange(0, kConfigureTimeoutBatchSize)),
				Poco::Data::Keywords::into(Candidates), Poco::Data::Keywords::use(Window);
			SelectExpired.execute();

			bool AnyConfigureExpired = false;
			for (const auto &Row : Candidates) {
				std::string CmdUUID = Row.get<0>();
				std::string Serial = Row.get<1>();
				const std::string &Details = Row.get<2>();
				Poco::Data::Statement ExpireOne(Sess);
				ExpireOne << ConvertParams(
								 "UPDATE CommandList SET Status='expired', Completed=? "
								 "WHERE UUID=? AND Command='configure' AND Status='pending' "
								 "AND Executed=0 AND Completed=0"),
					Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(CmdUUID);
				if (ExpireOne.execute() == 1) {
					AnyConfigureExpired = true;
					ConfigureCommandMetadata Meta;
					if (ExtractConfigureMetadata(Details, Meta)) {
						TimeoutEvents.push_back(
							PendingConfigureTimeoutEvent{Serial, CmdUUID, Meta.ConfigurationUUID});
					}
				}
			}

			if (AnyConfigureExpired) {
				Sess << ConvertParams("UPDATE Devices SET pendingConfiguration='', pendingConfigurationCmd='', "
									  "pendingUUID=0, modified=? WHERE EXISTS (SELECT 1 FROM CommandList "
									  "WHERE Command='configure' AND Status='expired' AND Executed=0 AND Completed=? "
									  "AND UUID=Devices.pendingConfigurationCmd AND SerialNumber=Devices.SerialNumber)"),
					Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(Now), Poco::Data::Keywords::now;
			}
			std::string St{"UPDATE CommandList SET Executed=?, Status=? WHERE submitted<? and executed=0 "
						   "AND Command<>'configure' AND (Command<>'upgrade' OR Completed=0)"};
			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(Status), Poco::Data::Keywords::use(Window);
			Update.execute();
			Transaction.commit();
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return;
		}
		EmitPendingConfigureTimeouts(TimeoutEvents, Now);
	}

	bool Storage::SetCommandLastTry(std::string &CommandUUID) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			auto Now = Utils::Now();
			std::string St{"UPDATE CommandList SET LastTry=? WHERE UUID=?"};

			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(CommandUUID);
			Update.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	void Storage::RemoveTimedOutCommands() {
		std::vector<PendingConfigureTimeoutEvent> TimeoutEvents;
		std::uint64_t Now = 0;
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Transaction Transaction(Sess);
			Poco::Data::Statement Update(Sess);

			Now = Utils::Now();
			auto Window = Now - CommandManager()->CommandTimeout();

			using CandidateTuple = Poco::Tuple<std::string, std::string, std::string>;
			std::vector<CandidateTuple> Candidates;
			Poco::Data::Statement SelectTimedOut(Sess);
			SelectTimedOut << ConvertParams(
								  "SELECT UUID, SerialNumber, Details FROM CommandList "
								  "WHERE Command='configure' AND Status IN ('executing','executed') "
								  "AND Executed>0 AND Executed<? AND Completed=0 "
								  "ORDER BY Executed ASC " +
								  ComputeRange(0, kConfigureTimeoutBatchSize)),
				Poco::Data::Keywords::into(Candidates), Poco::Data::Keywords::use(Window);
			SelectTimedOut.execute();

			for (const auto &Row : Candidates) {
				std::string CmdUUID = Row.get<0>();
				std::string Serial = Row.get<1>();
				const std::string &Details = Row.get<2>();
				Poco::Data::Statement TimeoutOne(Sess);
				TimeoutOne << ConvertParams(
								  "UPDATE CommandList SET Status='timedout', Completed=? "
								  "WHERE UUID=? AND Command='configure' AND Status IN ('executing','executed') "
								  "AND Executed>0 AND Executed<? AND Completed=0"),
					Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(CmdUUID),
					Poco::Data::Keywords::use(Window);
				if (TimeoutOne.execute() == 1) {
					ConfigureCommandMetadata Meta;
					if (ExtractConfigureMetadata(Details, Meta)) {
						TimeoutEvents.push_back(
							PendingConfigureTimeoutEvent{Serial, CmdUUID, Meta.ConfigurationUUID});
					}
				}
			}

			std::string St{"UPDATE CommandList SET Executed=?, Status='timedout' WHERE Submitted<? "
						   "and completed=0 AND Command<>'configure'"};
			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(Window);
			Update.execute();
			Transaction.commit();
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return;
		}
		EmitPendingConfigureTimeouts(TimeoutEvents, Now);
	}

	bool Storage::SetCommandTimedOut(std::string &CommandUUID) {
		std::optional<PendingConfigureTimeoutEvent> TimeoutEvent;
		std::uint64_t Now = 0;
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Transaction Transaction(Sess);
			Now = Utils::Now();
			auto Status = to_string(Storage::CommandExecutionType::COMMAND_TIMEDOUT);

			GWObjects::CommandDetails Existing;
			if (ReadCommandRecord(Sess, CommandUUID, Existing) &&
				Existing.Command == uCentralProtocol::CONFIGURE) {
				Poco::Data::Statement Update(Sess);
				Update << ConvertParams(
							  "UPDATE CommandList SET Status='timedout', Completed=? "
							  "WHERE UUID=? AND Command='configure' AND Completed=0 "
							  "AND Status IN ('pending','executing','executed')"),
					Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(CommandUUID);
				if (Update.execute() == 1) {
					ConfigureCommandMetadata Meta;
					if (ExtractConfigureMetadata(Existing.Details, Meta)) {
						TimeoutEvent = PendingConfigureTimeoutEvent{Existing.SerialNumber,
																	CommandUUID,
																	Meta.ConfigurationUUID};
					}
				}
				Transaction.commit();
			} else {
				Poco::Data::Statement Update(Sess);
				std::string St{"UPDATE CommandList SET Executed=?, Status=? "
							   "WHERE UUID=? AND (Command<>'upgrade' OR Completed=0)"};
				Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
					Poco::Data::Keywords::use(Status), Poco::Data::Keywords::use(CommandUUID);
				Update.execute();
				Transaction.commit();
			}
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
		if (TimeoutEvent.has_value()) {
			EmitConfigureTimeoutKafkaEvent(TimeoutEvent->SerialNumber, Now,
										   TimeoutEvent->CommandUUID,
										   TimeoutEvent->ConfigurationUUID);
		}
		return true;
	}

	bool Storage::ReadCommandRecord(Poco::Data::Session &Session, const std::string &UUID,
									GWObjects::CommandDetails &Command, bool LockRow) {
		Poco::Data::Statement Select(Session);
		auto Key = UUID;
		std::string SQL = "SELECT " + DB_Command_SelectFields + " FROM CommandList WHERE UUID=?";
		if (LockRow && dbType_ != sqlite) {
			SQL += " FOR UPDATE";
		}
		CommandDetailsRecordTuple Record;
		Select << ConvertParams(SQL), Poco::Data::Keywords::into(Record), Poco::Data::Keywords::use(Key);
		Select.execute();
		if (Select.rowsExtracted() == 0) {
			return false;
		}
		ConvertCommandRecord(Record, Command);
		return true;
	}

	bool Storage::GetCommand(const std::string &UUID, GWObjects::CommandDetails &Command) {
		try {
			auto Session = Pool_->get();
			return ReadCommandRecord(Session, UUID, Command);
		} catch (const Poco::Exception &E) {
			Logger().log(E);
			return false;
		}
	}

	void Storage::ClearQueuedConfigureOwner(Poco::Data::Session &Session, std::string &SerialNumber,
											 std::string &UUID) {
		auto Now = Utils::Now();
		Session << ConvertParams("UPDATE Devices SET pendingConfiguration='', pendingConfigurationCmd='', "
								 "pendingUUID=0, modified=? WHERE SerialNumber=? AND pendingConfigurationCmd=?"),
			Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(SerialNumber),
			Poco::Data::Keywords::use(UUID), Poco::Data::Keywords::now;
	}

	Storage::CommandDeletion Storage::DeleteCommand(const GWObjects::CommandDetails &Command) {
		try {
			auto Sess = Pool_->get();
			Poco::Data::Transaction Transaction(Sess);
			auto UUID = Command.UUID;
			if (Command.Command == uCentralProtocol::CONFIGURE) {
				GWObjects::CommandDetails Current;
				if (!ReadCommandRecord(Sess, UUID, Current, true)) {
					return CommandDeletion::Failed;
				}
				if (QueuedConfigure(Current)) {
					ClearQueuedConfigureOwner(Sess, Current.SerialNumber, UUID);
				}
			}
			Poco::Data::Statement Delete(Sess);

			auto St = "DELETE FROM CommandList WHERE UUID=?" + CommandDeletionFilter;

			Delete << ConvertParams(St), Poco::Data::Keywords::use(UUID);
			if (Delete.execute() != 1) {
				GWObjects::CommandDetails Current;
				return Command.Command == uCentralProtocol::UPGRADE && ReadCommandRecord(Sess, UUID, Current)
						   ? CommandDeletion::Protected : CommandDeletion::Failed;
			}
			Delete.reset(Sess);
			St = "DELETE FROM FileUploads WHERE UUID=?";
			Delete << ConvertParams(St), Poco::Data::Keywords::use(UUID);
			Delete.execute();
			Transaction.commit();
			return CommandDeletion::Deleted;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return CommandDeletion::Failed;
	}

	bool Storage::GetNewestCommands(std::string &SerialNumber, uint64_t HowMany,
									std::vector<GWObjects::CommandDetails> &Commands) {
		try {
			CommandDetailsRecordList Records;

			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select(Sess);

			std::string st{"SELECT " + DB_Command_SelectFields +
						   " FROM CommandList WHERE SerialNumber=? ORDER BY Submitted DESC " +
						   ComputeRange(0, HowMany)};
			Select << ConvertParams(st), Poco::Data::Keywords::into(Records),
				Poco::Data::Keywords::use(SerialNumber);
			Select.execute();

			for (const auto &record : Records) {
				GWObjects::CommandDetails R;
				ConvertCommandRecord(record, R);
				Commands.push_back(R);
			}
			Select.reset(Sess);
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::GetReadyToExecuteCommands(uint64_t Offset, uint64_t HowMany,
											std::vector<GWObjects::CommandDetails> &Commands) {

		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select(Sess);

			auto Now = Utils::Now();
			std::string St{"SELECT " + DB_Command_SelectFields +
						   " FROM CommandList "
						   " WHERE ((RunAt<=?) And (Executed=0) And (Command<>'configure' OR Status='pending') "
						   "AND (Command<>'upgrade' OR (" + PendingUpgradeDispatch + ")) And (LastTry=0 or (" +
						   std::to_string(Now) + "-LastTry)>" +
						   std::to_string(CommandManager()->CommandRetry()) +
						   ")) ORDER BY Submitted ASC "};
			CommandDetailsRecordList Records;

			std::string SS = ConvertParams(St) + ComputeRange(Offset, HowMany);
			Select << SS, Poco::Data::Keywords::into(Records), Poco::Data::Keywords::use(Now);
			Select.execute();

			for (const auto &record : Records) {
				GWObjects::CommandDetails R;
				ConvertCommandRecord(record, R);
				if (GetAPServer()->Connected(Utils::SerialNumberToInt(R.SerialNumber)))
					Commands.push_back(R);
			}
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::CommandExecuted(std::string &UUID) {
		try {
			auto Now = Utils::Now();

			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			std::string St{"UPDATE CommandList SET Executed=? WHERE UUID=?"};

			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(UUID);

			Update.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::CommandCompleted(std::string &UUID, Poco::JSON::Object::Ptr ReturnVars,
								   const std::chrono::duration<double, std::milli> &execution_time,
								   bool FullCommand) {
		try {

			auto Now = FullCommand ? Utils::Now() : 0;

			// Parse the result to get the ErrorText and make sure that this is a JSON document
			uint64_t ErrorCode = 0;
			std::string ErrorText, ResultStr;

			if (ReturnVars->has("result")) {
				auto ResultObj = ReturnVars->get("result");
				auto ResultFields = ResultObj.extract<Poco::JSON::Object::Ptr>();
				if (ResultFields->has("status")) {
					auto StatusObj = ResultFields->get("status");
					auto StatusInnerObj = StatusObj.extract<Poco::JSON::Object::Ptr>();
					if (StatusInnerObj->has("error"))
						ErrorCode = StatusInnerObj->get("error");
					if (StatusInnerObj->has("text"))
						ErrorText = StatusInnerObj->get("text").toString();

					std::stringstream ResultText;
					Poco::JSON::Stringifier::stringify(ResultObj, ResultText);
					ResultStr = ResultText.str();
				}
			}

			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			auto Status = to_string(Storage::CommandExecutionType::COMMAND_COMPLETED);
			std::string St{"UPDATE CommandList SET Completed=?, ErrorCode=?, ErrorText=?, "
						   "Results=?, Status=?, executionTime=? WHERE UUID=?"};
			double tET{execution_time.count()};
			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(ErrorCode), Poco::Data::Keywords::use(ErrorText),
				Poco::Data::Keywords::use(ResultStr), Poco::Data::Keywords::use(Status),
				Poco::Data::Keywords::use(tET), Poco::Data::Keywords::use(UUID);
			Update.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	/*
	bool Storage::SetCommandStatus(std::string & CommandUUID, std::uint64_t Error, const char
	*ErrorText) { try { Poco::Data::Session Sess = Pool_->get(); auto Now = Utils::Now(); uint64_t
	Size = 0, WaitForFile = 0;

			Poco::Data::Statement Update(Sess);

			std::string St{
				"UPDATE CommandList SET WaitingForFile=?, AttachDate=?, AttachSize=?, ErrorText=?,
	Completed=?  WHERE UUID=?"};

			Update << ConvertParams(St),
				Poco::Data::Keywords::use(WaitForFile),
				Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(Size),
				Poco::Data::Keywords::use(ErrorText),
				Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(UUID);
			Update.execute();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}
*/

	bool Storage::CancelWaitFile(std::string &UUID, std::string &ErrorText) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			auto Now = Utils::Now();
			uint64_t Size = 0, WaitForFile = 0;

			Poco::Data::Statement Update(Sess);

			std::string St{"UPDATE CommandList SET WaitingForFile=?, AttachDate=?, AttachSize=?, "
						   "ErrorText=?, Completed=?  WHERE UUID=?"};

			Update << ConvertParams(St), Poco::Data::Keywords::use(WaitForFile),
				Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(Size),
				Poco::Data::Keywords::use(ErrorText), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(UUID);
			Update.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::AttachFileDataToCommand(const std::string &UUID,
										  const std::stringstream &FileContent,
										  const std::string &Type, const std::string &SerialNumber,
										  const std::string &Command, bool Deferred) {
		try {
			auto Now = Utils::Now();
			uint64_t WaitForFile = 0;
			uint64_t Size = FileContent.str().size();
			auto tmp_uuid = UUID;

			Poco::Data::Session Sess = Pool_->get();

			if (Size < FileUploader()->MaxSize()) {

				Poco::Data::BLOB TheBlob;

				TheBlob.appendRaw((const unsigned char *)FileContent.str().c_str(),
								  FileContent.str().size());
				Sess.begin();
				Poco::Data::Statement Insert(Sess);
				std::string FileType{Type};

				std::string St2{
					"INSERT INTO FileUploads (UUID,Type,Created,FileContent) VALUES(?,?,?,?)"};

				Insert << ConvertParams(St2), Poco::Data::Keywords::use(tmp_uuid),
					Poco::Data::Keywords::use(FileType), Poco::Data::Keywords::use(Now),
					Poco::Data::Keywords::use(TheBlob);
				Insert.execute();
				Sess.commit();
			} else {
				poco_warning(Logger(), fmt::format("File {} is too large ({} >= {} max bytes).",
												   UUID, Size, FileUploader()->MaxSize()));
			}

			// update CommandList here to ensure that file us uploaded
			Sess.begin();
			Poco::Data::Statement Statement(Sess);
			std::string StatementStr{"UPDATE CommandList SET WaitingForFile=?, AttachDate=?, "
									 "AttachSize=?, AttachType=? WHERE UUID=?"};

			std::string AttachType = Type;
			Statement << ConvertParams(StatementStr), Poco::Data::Keywords::use(WaitForFile),
				Poco::Data::Keywords::use(Now), Poco::Data::Keywords::use(Size),
				Poco::Data::Keywords::use(AttachType), Poco::Data::Keywords::use(tmp_uuid);

			// get the number of affected rows due to UPDATE
			std::size_t Affected = Statement.execute();
			Sess.commit();

			if (Affected == 0 && !SerialNumber.empty()) {
				GWObjects::CommandDetails TempCmd;
				TempCmd.UUID = UUID;
				TempCmd.SerialNumber = SerialNumber;
				TempCmd.Command = Command.empty() ? uCentralProtocol::TRACE : Command;
				TempCmd.Status = to_string(CommandExecutionType::COMMAND_EXECUTED);
				TempCmd.Submitted = Now;
				TempCmd.Executed = Now;
				TempCmd.Completed = 0;
				TempCmd.RunAt = 0;
				TempCmd.ErrorCode = 0;
				TempCmd.WaitingForFile = 0;
				TempCmd.AttachDate = Now;
				TempCmd.AttachSize = Size;
				TempCmd.AttachType = Type;
				TempCmd.lastTry = 0;
				TempCmd.deferred = Deferred;

				Poco::Data::Session Sess2 = Pool_->get();
				Sess2.begin();
				Poco::Data::Statement TempInsert(Sess2);
				std::string InsertSt{"INSERT INTO CommandList ( " + DB_Command_SelectFields +
									 " ) VALUES( " + DB_Command_InsertValues + " )"};
				CommandDetailsRecordTuple R;
				ConvertCommandRecord(TempCmd, R);
				TempInsert << ConvertParams(InsertSt), Poco::Data::Keywords::use(R);
				try {
					TempInsert.execute();
					Sess2.commit();
				} catch (const Poco::Exception &E) {
					Sess2.rollback();

					// If the insert failed, verify that another thread already created
					// the CommandList row before retrying the attachment update.
					GWObjects::CommandDetails ExistingCmd;
					if (!GetCommand(UUID, ExistingCmd)) {
						Logger().log(E);
						return false;
					}

					// performs UPDATE again if command already inserted and no other db error
					// occured
					Poco::Data::Session Sess3 = Pool_->get();
					Sess3.begin();
					Poco::Data::Statement Statement2(Sess3);
					Statement2 << ConvertParams(StatementStr),
						Poco::Data::Keywords::use(WaitForFile), Poco::Data::Keywords::use(Now),
						Poco::Data::Keywords::use(Size), Poco::Data::Keywords::use(AttachType),
						Poco::Data::Keywords::use(tmp_uuid);
					Statement2.execute();
					Sess3.commit();
				}
			}

			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::GetAttachedFileContent(std::string &UUID, const std::string &SerialNumber,
										 std::string &FileContent, std::string &Type,
										 int &WaitingForFile) {
		try {
			Poco::Data::BLOB L;
			/*
						"UUID			VARCHAR(64) PRIMARY KEY, "
						"Type			VARCHAR(32), "
						"Created 		BIGINT, "
						"FileContent	BYTEA"
			*/
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select1(Sess);

			std::string TmpSerialNumber;
			std::string st1{
				"SELECT SerialNumber, Command , WaitingForFile FROM CommandList WHERE UUID=?"};
			std::string Command;
			Select1 << ConvertParams(st1), Poco::Data::Keywords::into(TmpSerialNumber),
				Poco::Data::Keywords::into(Command), Poco::Data::Keywords::into(WaitingForFile),
				Poco::Data::Keywords::use(UUID);
			Select1.execute();

			if (TmpSerialNumber != SerialNumber) {
				return false;
			}

			std::string St2{"SELECT FileContent, Type FROM FileUploads WHERE UUID=?"};
			Poco::Data::Statement Select2(Sess);
			Select2 << ConvertParams(St2), Poco::Data::Keywords::into(L),
				Poco::Data::Keywords::into(Type), Poco::Data::Keywords::use(UUID);
			Select2.execute();
			FileContent.assign(L.content().begin(), L.content().end());
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::SetCommandResult(std::string &UUID, std::string &Result) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Update(Sess);

			auto Now = Utils::Now();
			auto Status = to_string(Storage::CommandExecutionType::COMMAND_COMPLETED);
			std::string St{"UPDATE CommandList SET Completed=?, Results=?, Status=? WHERE UUID=?"};

			Update << ConvertParams(St), Poco::Data::Keywords::use(Now),
				Poco::Data::Keywords::use(Result), Poco::Data::Keywords::use(Status),
				Poco::Data::Keywords::use(UUID);
			Update.execute();
			Sess.commit();
			return true;

		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::RemoveAttachedFile(std::string &UUID) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Delete(Sess);

			std::string St{"DELETE FROM FileUploads WHERE UUID=?"};

			Delete << ConvertParams(St), Poco::Data::Keywords::use(UUID);
			Delete.execute();
			Sess.commit();
			return true;

		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::RemoveUploadedFilesRecordsOlderThan(uint64_t Date) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Delete(Sess);

			std::string St1{"delete from FileUploads where Created<?"};
			Delete << ConvertParams(St1), Poco::Data::Keywords::use(Date);
			Delete.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::RemoveCommandListRecordsOlderThan(uint64_t Date) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Sess.begin();
			Poco::Data::Statement Delete(Sess);

			const auto St1 = "DELETE FROM CommandList WHERE Submitted<?" + CommandDeletionFilter;
			Delete << ConvertParams(St1), Poco::Data::Keywords::use(Date);
			Delete.execute();
			Sess.commit();
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

	bool Storage::AnalyzeCommands(Types::CountedMap &R) {
		try {
			Poco::Data::Session Sess = Pool_->get();
			Poco::Data::Statement Select(Sess);

			Select << "SELECT Command from CommandList";
			Select.execute();

			Poco::Data::RecordSet RSet(Select);

			bool More = RSet.moveFirst();
			while (More) {
				auto Command = RSet[0].convert<std::string>();
				if (!Command.empty())
					UpdateCountedMap(R, Command);
				More = RSet.moveNext();
			}
			return true;
		} catch (const Poco::Exception &E) {
			Logger().log(E);
		}
		return false;
	}

} // namespace OpenWifi
