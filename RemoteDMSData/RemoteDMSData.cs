/*
****************************************************************************
*  Copyright (c) 2025,  Skyline Communications NV  All Rights Reserved.    *
****************************************************************************

By using this script, you expressly agree with the usage terms and
conditions set out below.
This script and all related materials are protected by copyrights and
other intellectual property rights that exclusively belong
to Skyline Communications.

A user license granted for this script is strictly for personal use only.
This script may not be used in any way by anyone without the prior
written consent of Skyline Communications. Any sublicensing of this
script is forbidden.

Any modifications to this script by the user are only allowed for
personal use and within the intended purpose of the script,
and will remain the sole responsibility of the user.
Skyline Communications will not be responsible for any damages or
malfunctions whatsoever of the script resulting from a modification
or adaptation by the user.

The content of this script is confidential information.
The user hereby agrees to keep this confidential information strictly
secret and confidential and not to disclose or reveal it, in whole
or in part, directly or indirectly to any person, entity, organization
or administration without the prior written consent of
Skyline Communications.

Any inquiries can be addressed to:

	Skyline Communications NV
	Ambachtenstraat 33
	B-8870 Izegem
	Belgium
	Tel.	: +32 51 31 35 69
	Fax.	: +32 51 31 01 29
	E-mail	: info@skyline.be
	Web		: www.skyline.be
	Contact	: Ben Vandenberghe

****************************************************************************
Revision History:

DATE		VERSION		AUTHOR			COMMENTS

01/12/2025	1.0.0.1		Pieter Van Compernolle, Skyline	Initial version
****************************************************************************
*/

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Skyline.DataMiner.Analytics.GenericInterface;
using Skyline.DataMiner.Net;
using Skyline.DataMiner.Net.Messages;
using Skyline.DataMiner.Net.SubscriptionFilters;

namespace RemoteDMSData
{
    /// <summary>
    /// Represents a data source.
    /// See: https://aka.dataminer.services/gqi-external-data-source for a complete example.
    /// </summary>
    [GQIMetaData(Name = "Remote Alarms")]
    public sealed class RemoteDMSData : IGQIDataSource
        , IGQIOnInit
        , IGQIInputArguments
        , IGQIOnPrepareFetch
        , IGQIUpdateable
        , IGQIOnDestroy
    {
		private readonly GQIStringArgument _argRemoteDMS = new GQIStringArgument("Remote DMS") { IsRequired = true };
		private readonly GQIStringArgument _argAuthTicket = new GQIStringArgument("Authentication Ticket for the remote DMS") { IsRequired = true };
		private IGQILogger _logger;
		private String _remoteDMS;
		private Guid _authTicket;
		private Connection _conn;
		private IGQIUpdater _updater;

		private AlarmCollection _alarmCollection;

		public OnInitOutputArgs OnInit(OnInitInputArgs args)
        {
			// Initialize the data source
			// See: https://aka.dataminer.services/igqioninit-oninit
			_logger = args.Logger;
			

			return default;
        }

        public GQIArgument[] GetInputArguments()
        {
			// Define data source input arguments
			// See: https://aka.dataminer.services/igqiinputarguments-getinputarguments
			return new GQIArgument[] { _argRemoteDMS, _argAuthTicket };

		}

		public OnArgumentsProcessedOutputArgs OnArgumentsProcessed(OnArgumentsProcessedInputArgs args)
        {
            // Process input argument values
            // See: https://aka.dataminer.services/igqiinputarguments-onargumentsprocessed

			_remoteDMS = args.GetArgumentValue<string>(_argRemoteDMS);
			_authTicket = Guid.ParseExact(args.GetArgumentValue<string>(_argAuthTicket),  "N");
			
			return default;
        }

        public GQIColumn[] GetColumns()
        {
			// Define data source columns
			// See: https://aka.dataminer.services/igqidatasource-getcolumns
			return new GQIColumn[]
			{
				new GQIStringColumn("Alarm TreeID"),
				new GQIStringColumn("Element Name"),
				new GQIStringColumn("Parameter Name"),
				new GQIStringColumn("Value"),
				new GQIStringColumn("Severity"),
				new GQIDateTimeColumn("Time"),
			};
		}
		   
        public OnPrepareFetchOutputArgs OnPrepareFetch(OnPrepareFetchInputArgs args)
        {
			// Prepare data source for fetching
			// See: https://aka.dataminer.services/igqionpreparefetch-onpreparefetch
			
			Connect();
			Subscribe();

			return default;
        }

		private void Subscribe()
		{
			_logger.Debug($"Subscribing to alarms from remote DMS {_remoteDMS}.");	
			_conn.OnNewMessage += Connection_OnNewMessage;

			_conn.SubscribePiggyBacked(null, null);

			SubscriptionFilter[] filters = new SubscriptionFilter[]
			{
				new SubscriptionFilter(typeof(AlarmEventMessage))
			};

			_conn.HandleMessage(new UpdateSubscriptionMultiMessage()
			{
				Updates = new UpdateSubscriptionMessage[] {
						new UpdateSubscriptionMessage{
							Filters = filters,
							SetID = "_RemoteDMSDataAlarms",
							UpdateType = SubscriptionUpdateType.Replace
						}
				}
			});

			_logger.Debug($"Subscription request sent to remote DMS {_remoteDMS}.");
		}

		private void Connect()
		{
			_logger.Debug($"Connecting to remote DMS {_remoteDMS}.");

			_conn = ConnectionSettings.GetConnection(_remoteDMS);
			
			_conn.OnAbnormalClose += (s, e) =>
			{
				_logger.Debug($"Connection to remote DMS {_remoteDMS} closed abnormally: {e.Reason}");
			};
			_conn.OnSubscriptionComplete += (s, e) =>
			{
				_logger.Debug($"Subscription to remote DMS {_remoteDMS} completed successfully.");
			};
			_conn.OnClose += (e) =>
			{
				_logger.Debug($"Connection to remote DMS {_remoteDMS} closed successfully.");
			};

			_conn.AuthenticateUsingTicket(_authTicket);
			_logger.Debug($"Connected and authenticated to remote DMS {_remoteDMS}.");
		}

		private void Connection_OnNewMessage(object sender, NewMessageEventArgs e)
		{
			_logger.Debug($"Received message of type {e.Message.GetType().Name} from remote DMS {_remoteDMS}.");

			if (e.Message is AlarmEventMessage && _alarmCollection != null)
				_alarmCollection.AddAlarm((AlarmEventMessage)e.Message);
		}

		public void OnStartUpdates(IGQIUpdater updater)
        {
            // Enable the data source to send updates
            // See: https://aka.dataminer.services/igqiupdateable-onstartupdates
			_updater = updater;
			_alarmCollection = new AlarmCollection(_updater);
		}

        public GQIPage GetNextPage(GetNextPageInputArgs args)
        {
            // Define data source rows
            // See: https://aka.dataminer.services/igqidatasource-getnextpage
			if (_alarmCollection != null)
				return _alarmCollection.ToGQIPage();

			return new GQIPage(new GQIRow[0]);
		}

        public void OnStopUpdates()
        {
            // Stop sending updates
            // See: https://aka.dataminer.services/igqiupdateable-onstopupdates
        }

        public OnDestroyOutputArgs OnDestroy(OnDestroyInputArgs args)
        {
            // Clean up the data source
            // See: https://aka.dataminer.services/igqiondestroy-ondestroy

			_logger.Debug("Destroying RemoteDMSData data source.");
			_conn?.Close();

			return default;
        }
    }

	internal class AlarmCollection
	{
		private IGQIUpdater _updater;
		public AlarmCollection(IGQIUpdater updater)
		{
			_updater = updater;
		}

		internal GQIPage ToGQIPage()
		{
			return new GQIPage(ToGQIRows().ToArray())
			{
				HasNextPage = false,
			};
		}

		internal List<GQIRow> ToGQIRows()
		{
			var rows = new List<GQIRow>();
			foreach (var alarm in _alarms.Values)
			{
				rows.Add(AlarmToRow(alarm));
			}
			return rows;
		}

		private GQIRow AlarmToRow(AlarmEventMessage alarm)
		{
			return new GQIRow(alarm.TreeID.ToString(), new GQICell[]
			{
				new GQICell() { Value = alarm.TreeID.ToString() },
				new GQICell() { Value = alarm.ElementName },
				new GQICell() { Value = alarm.ParameterName},
				new GQICell() { Value = alarm.Value.ToString() },
				new GQICell() { Value = alarm.Severity.ToString() },
				new GQICell() { Value = alarm.TimeOfArrival.ToUniversalTime() },	
			});
		}


		ConcurrentDictionary<AlarmTreeID, AlarmEventMessage> _alarms = new ConcurrentDictionary<AlarmTreeID, AlarmEventMessage>();	

		internal void AddAlarm(AlarmEventMessage alarm)
		{
			// Add alarm to collection
			// ...
			if (_alarms.ContainsKey(alarm.TreeID))
			{
				_alarms.AddOrUpdate(alarm.TreeID, alarm, (key, oldValue) => alarm);
				_updater.UpdateRow(AlarmToRow(alarm));
			}
			else
			{
				_alarms.TryAdd(alarm.TreeID, alarm);
				_updater.AddRow(AlarmToRow(alarm));
			}
			//_alarms.AddOrUpdate(alarm.TreeID, alarm, (key, oldValue) => alarm);

			
		}
	}
}
