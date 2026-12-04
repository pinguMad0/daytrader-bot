using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Pipes;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using NinjaTrader.Cbi;
using NinjaTrader.NinjaScript;

namespace NinjaTrader.NinjaScript.AddOns
{
    /// <summary>
    /// Read-only account snapshot exporter for local reconciliation.
    /// This AddOn has no order creation, modification, cancellation, or submission code.
    /// </summary>
    public class DaytraderReconciliationAddOn : AddOnBase
    {
        private readonly object sync = new object();
        private readonly object errorSync = new object();
        private readonly object eventSync = new object();
        private readonly SortedDictionary<int, string> eventFrames = new SortedDictionary<int, string>();
        private Account account;
        private string accountName;
        private string configuredPipeName;
        private int configuredSnapshotMilliseconds;
        private NamedPipeClientStream pipe;
        private CancellationTokenSource cancellation;
        private System.Threading.Timer snapshotTimer;
        private string pipeName;
        private string instrumentFullName;
        private string vendorInstrumentFullName;
        private string sessionId;
        private int runEpoch;
        private int sequence;
        private string pendingSnapshot;
        private int pendingSnapshotSequence;
        private bool connected;
        private bool initialized;
        private bool stopped = true;
        private int callbackActive;
        private bool resetLatched;
        private FileStream eventJournal;
        private string eventJournalPath;
        private string streamId;
        private int eventSequence;
        private int acknowledgedEventSequence;
        private string eventStreamFault;
        private DateTime lastErrorReport = DateTime.MinValue;

        [NinjaScriptProperty]
        [System.ComponentModel.DisplayName("Account name")]
        [System.ComponentModel.Description("Exact simulation account name used for read-only snapshots.")]
        public string AccountName { get; set; }

        [NinjaScriptProperty]
        [System.ComponentModel.DisplayName("Instrument full name")]
        [System.ComponentModel.Description("Exact futures instrument, for example MNQ DEC26.")]
        public string InstrumentFullName { get; set; }

        [NinjaScriptProperty]
        [System.ComponentModel.DisplayName("Named pipe")]
        [System.ComponentModel.Description("Local named pipe used by the Python read-only listener.")]
        public string PipeName { get; set; }

        [NinjaScriptProperty]
        [System.ComponentModel.DataAnnotations.Range(200, 10000)]
        [System.ComponentModel.DisplayName("Snapshot milliseconds")]
        [System.ComponentModel.Description("Interval between read-only account snapshots.")]
        public int SnapshotMilliseconds { get; set; }

        [NinjaScriptProperty]
        [System.ComponentModel.DisplayName("Configuration file name")]
        [System.ComponentModel.Description("Local JSON file in the Custom AddOns folder used for account configuration.")]
        public string ConfigFileName { get; set; }

        protected override void OnStateChange()
        {
            if (State == State.SetDefaults)
            {
                Name = "DaytraderReconciliationAddOn";
                Description = "Read-only NinjaTrader account snapshots for local reconciliation.";
                AccountName = "";
                InstrumentFullName = "MNQ DEC26";
                PipeName = "daytrader-reconcile";
                SnapshotMilliseconds = 1000;
                ConfigFileName = "DaytraderReconciliationAddOn.json";
            }
            else if (State == State.Active)
            {
                Initialize();
            }
            else if (State == State.Terminated)
            {
                Stop();
            }
        }

        private void Initialize()
        {
            accountName = AccountName;
            instrumentFullName = InstrumentFullName;
            vendorInstrumentFullName = instrumentFullName;
            configuredPipeName = PipeName;
            configuredSnapshotMilliseconds = SnapshotMilliseconds;
            string addOnDirectory = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.MyDocuments),
                "NinjaTrader 8",
                "bin",
                "Custom",
                "AddOns");
            string configPath = Path.Combine(addOnDirectory, ConfigFileName);
            if (File.Exists(configPath))
            {
                string config = File.ReadAllText(configPath);
                if (string.IsNullOrWhiteSpace(accountName))
                    accountName = JsonStringField(config, "account");
                if (JsonStringField(config, "instrument") != null)
                    instrumentFullName = JsonStringField(config, "instrument");
                vendorInstrumentFullName = instrumentFullName;
                if (JsonStringField(config, "vendor_instrument") != null)
                    vendorInstrumentFullName = JsonStringField(config, "vendor_instrument");
                if (JsonStringField(config, "pipe_name") != null)
                    configuredPipeName = JsonStringField(config, "pipe_name");
                int configuredInterval = JsonIntField(config, "snapshot_milliseconds");
                if (configuredInterval > 0)
                    configuredSnapshotMilliseconds = configuredInterval;
            }
            if (string.IsNullOrWhiteSpace(accountName))
            {
                Print("DaytraderReconciliationAddOn: account is required in the local JSON configuration.");
                return;
            }
            if (string.IsNullOrWhiteSpace(configuredPipeName)
                || string.IsNullOrWhiteSpace(instrumentFullName)
                || string.IsNullOrWhiteSpace(vendorInstrumentFullName))
            {
                Print("DaytraderReconciliationAddOn: PipeName, InstrumentFullName, and vendor instrument are required.");
                return;
            }

            lock (Account.All)
                account = Account.All.FirstOrDefault(a => a.Name == accountName);
            if (account == null)
            {
                Print("DaytraderReconciliationAddOn: configured account was not found.");
                return;
            }

            eventJournalPath = Path.Combine(addOnDirectory, "DaytraderReconciliationAddOn.events.jsonl");
            try
            {
                InitializeEventJournal();
            }
            catch (Exception ex)
            {
                Print("DaytraderReconciliationAddOn: event journal initialization failed: " + ex.Message);
                return;
            }

            pipeName = configuredPipeName;
            sessionId = Guid.NewGuid().ToString("N");
            runEpoch = 0;
            sequence = 0;
            pendingSnapshot = null;
            pendingSnapshotSequence = 0;
            resetLatched = false;
            cancellation = new CancellationTokenSource();
            initialized = true;
            stopped = false;
            Connection.ConnectionStatusUpdate += OnConnectionStatusUpdate;
            Account.SimulationAccountReset += OnSimulationAccountReset;
            account.OrderUpdate += OnOrderUpdate;
            account.ExecutionUpdate += OnExecutionUpdate;
            account.PositionUpdate += OnPositionUpdate;
            Print("DaytraderReconciliationAddOn: native account subscriptions attached.");
            snapshotTimer = new System.Threading.Timer(SendSnapshotSafely, null, 250, configuredSnapshotMilliseconds);
            Print("DaytraderReconciliationAddOn: initialized; waiting for local listener.");
        }

        private void Stop()
        {
            System.Threading.Timer timerToDispose;
            lock (sync)
            {
                stopped = true;
                initialized = false;
                timerToDispose = snapshotTimer;
                snapshotTimer = null;
                if (cancellation != null)
                    cancellation.Cancel();
                CleanupPipe();
            }
            Connection.ConnectionStatusUpdate -= OnConnectionStatusUpdate;
            Account.SimulationAccountReset -= OnSimulationAccountReset;
            if (account != null)
            {
                account.OrderUpdate -= OnOrderUpdate;
                account.ExecutionUpdate -= OnExecutionUpdate;
                account.PositionUpdate -= OnPositionUpdate;
            }
            if (timerToDispose != null)
            {
                timerToDispose.Dispose();
                System.Diagnostics.Stopwatch cleanupWatch = System.Diagnostics.Stopwatch.StartNew();
                while (Volatile.Read(ref callbackActive) != 0 && cleanupWatch.ElapsedMilliseconds < 2000)
                    Thread.Sleep(10);
                if (Volatile.Read(ref callbackActive) != 0)
                    Print("DaytraderReconciliationAddOn: timed out waiting for snapshot callback cleanup.");
            }
            lock (eventSync)
            {
                if (eventJournal != null)
                {
                    eventJournal.Dispose();
                    eventJournal = null;
                }
            }
            if (cancellation != null)
            {
                cancellation.Dispose();
                cancellation = null;
            }
        }

        private void OnConnectionStatusUpdate(object sender, ConnectionStatusEventArgs e)
        {
            SendSnapshotSafely(null);
        }

        private void OnSimulationAccountReset(object sender, EventArgs e)
        {
            if ((Account)sender != account)
                return;
            lock (sync)
                resetLatched = true;
            SendSnapshotSafely(null);
        }

        private void OnOrderUpdate(object sender, OrderEventArgs e)
        {
            Print("DaytraderReconciliationAddOn: order callback received.");
            try
            {
                if (e == null || e.Order == null)
                    throw new InvalidOperationException("order update did not include an order");
                if (e.Order.Instrument.FullName != vendorInstrumentFullName)
                {
                    Print("DaytraderReconciliationAddOn: order callback ignored; expected vendor instrument "
                        + vendorInstrumentFullName + " but received " + e.Order.Instrument.FullName + ".");
                    return;
                }
                StringBuilder order = new StringBuilder();
                AppendOrderUpdate(order, e);
                AppendNativeEvent("order_event", "order", order.ToString());
                Print("DaytraderReconciliationAddOn: order event persisted.");
            }
            catch (Exception ex)
            {
                FaultEventStream(ex);
                return;
            }
            SendSnapshotSafely(null);
        }

        private void OnExecutionUpdate(object sender, ExecutionEventArgs e)
        {
            try
            {
                if (e == null || e.Execution == null)
                    throw new InvalidOperationException("execution update did not include an execution");
                if (e.Execution.Instrument.FullName != vendorInstrumentFullName)
                    return;
                StringBuilder execution = new StringBuilder();
                AppendExecutionUpdate(execution, e);
                AppendNativeEvent("execution_event", "execution", execution.ToString());
            }
            catch (Exception ex)
            {
                FaultEventStream(ex);
                return;
            }
            SendSnapshotSafely(null);
        }

        private void OnPositionUpdate(object sender, PositionEventArgs e)
        {
            if (e == null || e.Position == null || e.Position.Instrument.FullName != vendorInstrumentFullName)
                return;
            SendSnapshotSafely(null);
        }

        private void FaultEventStream(Exception error)
        {
            lock (eventSync)
            {
                if (eventStreamFault == null)
                    eventStreamFault = error.Message;
            }
            ReportError(error);
        }

        private void SendSnapshotSafely(object state)
        {
            if (Interlocked.Exchange(ref callbackActive, 1) == 1)
                return;
            try
            {
                if (stopped || !initialized)
                    return;
                EnsureConnected();
                if (connected)
                    SendSnapshot();
            }
            catch (Exception ex)
            {
                lock (sync)
                    CleanupPipe();
                ReportError(ex);
            }
            finally
            {
                Interlocked.Exchange(ref callbackActive, 0);
            }
        }

        private void EnsureConnected()
        {
            if (pipe != null && pipe.IsConnected && connected)
                return;

            CleanupPipe();
            pipe = new NamedPipeClientStream(".", pipeName, PipeDirection.InOut, PipeOptions.Asynchronous);
            RunBounded(() => pipe.Connect(5000), 6000, "named-pipe connect");
            string hello = RunBounded(() => ReadFrameAsync(pipe, cancellation.Token), 2000, "hello read");
            if (hello == null)
                throw new InvalidOperationException("empty reconciliation hello");
            if (JsonStringField(hello, "type") != "hello" || JsonIntField(hello, "version") != 1)
                throw new InvalidOperationException("unsupported reconciliation hello");
            if (JsonStringField(hello, "role") != "read_only")
                throw new InvalidOperationException("reconciliation role is not read_only");
            if (!JsonBooleanField(hello, "native_events"))
                throw new InvalidOperationException("listener does not support native events");
            if (!JsonHasField(hello, "event_cursor"))
                throw new InvalidOperationException("listener did not provide an event cursor");
            int eventCursor = JsonIntField(hello, "event_cursor");
            lock (eventSync)
            {
                if (eventStreamFault != null)
                    throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
                if (eventCursor < 0 || eventCursor > eventSequence)
                    throw new InvalidOperationException("listener event cursor exceeds the persisted native stream");
                acknowledgedEventSequence = eventCursor;
            }
            if (JsonStringField(hello, "account") != accountName)
                throw new InvalidOperationException("reconciliation account mismatch");
            if (JsonStringField(hello, "instrument") != instrumentFullName)
                throw new InvalidOperationException("reconciliation instrument mismatch");
            int negotiatedRunEpoch = JsonIntField(hello, "run_epoch");
            if (negotiatedRunEpoch <= 0)
                throw new InvalidOperationException("invalid run epoch");
            if (runEpoch != 0 && negotiatedRunEpoch != runEpoch)
            {
                sessionId = Guid.NewGuid().ToString("N");
                sequence = 0;
                pendingSnapshot = null;
                pendingSnapshotSequence = 0;
                resetLatched = false;
            }
            runEpoch = negotiatedRunEpoch;

            string handshake = "{\"type\":\"handshake\",\"version\":1"
                + ",\"session\":\"" + sessionId + "\""
                + ",\"run_epoch\":" + runEpoch.ToString(CultureInfo.InvariantCulture)
                + ",\"stream_id\":\"" + JsonEscape(streamId) + "\""
                + ",\"account\":\"" + JsonEscape(accountName) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrumentFullName) + "\"}";
            RunBounded(() => WriteFrameAsync(pipe, handshake, cancellation.Token), 1000, "handshake write");
            connected = true;
            Print("DaytraderReconciliationAddOn: handshake completed.");
        }

        private void SendSnapshot()
        {
            lock (eventSync)
            {
                if (eventStreamFault != null)
                    throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
            }
            if (pendingSnapshot == null)
            {
                pendingSnapshotSequence = sequence + 1;
                pendingSnapshot = BuildSnapshot(pendingSnapshotSequence);
            }
            int eventHighWater = JsonIntField(pendingSnapshot, "event_high_water");
            SendEventsThrough(eventHighWater);
            RunBounded(() => WriteFrameAsync(pipe, pendingSnapshot, cancellation.Token), 1000, "snapshot write");
            string acknowledgement = RunBounded(() => ReadFrameAsync(pipe, cancellation.Token), 2000, "snapshot acknowledgement read");
            if (JsonStringField(acknowledgement, "type") != "snapshot_ack"
                || JsonIntField(acknowledgement, "version") != 1
                || JsonStringField(acknowledgement, "session") != sessionId
                || JsonIntField(acknowledgement, "run_epoch") != runEpoch
                || JsonIntField(acknowledgement, "sequence") != pendingSnapshotSequence
                || JsonStringField(acknowledgement, "stream_id") != streamId
                || !JsonHasField(acknowledgement, "event_high_water")
                || JsonIntField(acknowledgement, "event_high_water") != eventHighWater)
                throw new InvalidOperationException("invalid snapshot acknowledgement");
            sequence = pendingSnapshotSequence;
            pendingSnapshot = null;
            pendingSnapshotSequence = 0;
        }

        private void SendEventsThrough(int highWater)
        {
            while (acknowledgedEventSequence < highWater)
            {
                int nextSequence = acknowledgedEventSequence + 1;
                string frame;
                lock (eventSync)
                {
                    if (eventStreamFault != null)
                        throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
                    if (!eventFrames.TryGetValue(nextSequence, out frame))
                        throw new InvalidOperationException("persisted native event replay range is incomplete");
                }
                RunBounded(() => WriteFrameAsync(pipe, frame, cancellation.Token), 1000, "event write");
                string acknowledgement = RunBounded(() => ReadFrameAsync(pipe, cancellation.Token), 2000, "event acknowledgement read");
                if (JsonStringField(acknowledgement, "type") != "event_ack"
                    || JsonIntField(acknowledgement, "version") != 1
                    || JsonStringField(acknowledgement, "session") != sessionId
                    || JsonIntField(acknowledgement, "run_epoch") != runEpoch
                    || JsonStringField(acknowledgement, "stream_id") != streamId
                    || JsonIntField(acknowledgement, "sequence") != nextSequence)
                    throw new InvalidOperationException("invalid event acknowledgement");
                acknowledgedEventSequence = nextSequence;
            }
        }

        private string BuildSnapshot(int snapshotSequence)
        {
            for (int attempt = 0; attempt < 3; attempt++)
            {
                int eventHighWater;
                lock (eventSync)
                {
                    if (eventStreamFault != null)
                        throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
                    eventHighWater = eventSequence;
                }
                StringBuilder json = new StringBuilder();
                json.Append("{\"type\":\"snapshot\",\"version\":1");
                AppendString(json, "session", sessionId);
                json.Append(",\"run_epoch\":").Append(runEpoch.ToString(CultureInfo.InvariantCulture));
                json.Append(",\"sequence\":").Append(snapshotSequence.ToString(CultureInfo.InvariantCulture));
                AppendString(json, "stream_id", streamId);
                json.Append(",\"event_high_water\":").Append(eventHighWater.ToString(CultureInfo.InvariantCulture));
                AppendString(json, "account", accountName);
                AppendString(json, "instrument", instrumentFullName);
                AppendString(json, "order_status", account.Connection.Status.ToString());
                AppendString(json, "price_status", account.Connection.PriceStatus.ToString());
                json.Append(",\"simulation_reset\":").Append(resetLatched ? "true" : "false");
                json.Append(",\"atomic\":false");

                int signedPosition = 0;
                double averagePrice = 0;
                bool hasPosition = false;
                bool averageAmbiguous = false;
                lock (account.Positions)
                {
                    foreach (Position position in account.Positions)
                    {
                        if (position.Instrument.FullName != vendorInstrumentFullName)
                            continue;
                        if (position.MarketPosition == MarketPosition.Long)
                            signedPosition += position.Quantity;
                        else if (position.MarketPosition == MarketPosition.Short)
                            signedPosition -= position.Quantity;
                        if (position.Quantity > 0 && position.AveragePrice > 0)
                        {
                            if (hasPosition && averagePrice != position.AveragePrice)
                                averageAmbiguous = true;
                            averagePrice = position.AveragePrice;
                            hasPosition = true;
                        }
                    }
                }
                json.Append(",\"position\":{\"signed_quantity\":").Append(signedPosition.ToString(CultureInfo.InvariantCulture));
                json.Append(",\"average_price\":").Append(hasPosition && !averageAmbiguous ? Number(averagePrice) : "null").Append("}");
                json.Append(",\"position_average_ambiguous\":").Append(averageAmbiguous ? "true" : "false");

                json.Append(",\"orders\":[");
                bool firstOrder = true;
                int foreignOrderCount = 0;
                lock (account.Orders)
                {
                    foreach (Order order in account.Orders)
                    {
                        if (order.Instrument.FullName != vendorInstrumentFullName)
                        {
                            foreignOrderCount++;
                            continue;
                        }
                        if (!firstOrder)
                            json.Append(",");
                        firstOrder = false;
                        AppendOrder(json, order);
                    }
                }
                json.Append("]");

                json.Append(",\"executions\":[");
                bool firstExecution = true;
                int foreignExecutionCount = 0;
                lock (account.Executions)
                {
                    foreach (Execution execution in account.Executions)
                    {
                        if (execution.Instrument.FullName != vendorInstrumentFullName)
                        {
                            foreignExecutionCount++;
                            continue;
                        }
                        if (!firstExecution)
                            json.Append(",");
                        firstExecution = false;
                        AppendExecution(json, execution);
                    }
                }
                json.Append("],\"foreign_order_count\":").Append(foreignOrderCount.ToString(CultureInfo.InvariantCulture));
                json.Append(",\"foreign_execution_count\":").Append(foreignExecutionCount.ToString(CultureInfo.InvariantCulture));
                json.Append("}");
                lock (eventSync)
                {
                    if (eventStreamFault != null)
                        throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
                    if (eventSequence == eventHighWater)
                        return json.ToString();
                }
            }
            throw new InvalidOperationException("snapshot collection repeatedly raced native account events");
        }

        private static void AppendOrder(StringBuilder json, Order order)
        {
            json.Append("{");
            json.Append("\"name\":\"").Append(JsonEscape(order.Name ?? "")).Append("\"");
            AppendString(json, "order_id", order.OrderId ?? "");
            AppendString(json, "action", order.OrderAction.ToString());
            AppendString(json, "order_type", order.OrderType.ToString());
            AppendString(json, "time_in_force", order.TimeInForce.ToString());
            AppendString(json, "state", order.OrderState.ToString());
            json.Append(",\"quantity\":").Append(order.Quantity.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"filled\":").Append(order.Filled.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"average_fill_price\":").Append(order.Filled > 0 ? Number(order.AverageFillPrice) : "null");
            json.Append(",\"limit_price\":").Append(order.LimitPrice > 0 ? Number(order.LimitPrice) : "null");
            json.Append(",\"stop_price\":").Append(order.StopPrice > 0 ? Number(order.StopPrice) : "null");
            AppendNullableString(json, "oco", order.Oco);
            AppendString(json, "time", Timestamp(order.Time));
            json.Append("}");
        }

        private static void AppendExecution(StringBuilder json, Execution execution)
        {
            json.Append("{");
            json.Append("\"execution_id\":\"").Append(JsonEscape(execution.ExecutionId ?? "")).Append("\"");
            AppendString(json, "name", execution.Name ?? "");
            AppendString(json, "order_id", execution.OrderId ?? "");
            AppendString(json, "side", execution.MarketPosition == MarketPosition.Long ? "buy" : "sell");
            json.Append(",\"quantity\":").Append(execution.Quantity.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"price\":").Append(Number(execution.Price));
            json.Append(",\"commission\":").Append(Number(execution.Commission));
            AppendString(json, "time", Timestamp(execution.Time));
            json.Append("}");
        }

        private static void AppendOrderUpdate(StringBuilder json, OrderEventArgs update)
        {
            Order order = update.Order;
            json.Append("{");
            json.Append("\"name\":\"").Append(JsonEscape(order.Name ?? "")).Append("\"");
            AppendString(json, "order_id", update.OrderId ?? order.OrderId ?? "");
            AppendString(json, "action", order.OrderAction.ToString());
            AppendString(json, "order_type", order.OrderType.ToString());
            AppendString(json, "time_in_force", order.TimeInForce.ToString());
            AppendString(json, "state", update.OrderState.ToString());
            json.Append(",\"quantity\":").Append(update.Quantity.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"filled\":").Append(update.Filled.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"average_fill_price\":").Append(update.Filled > 0 ? Number(update.AverageFillPrice) : "null");
            json.Append(",\"limit_price\":").Append(update.LimitPrice > 0 ? Number(update.LimitPrice) : "null");
            json.Append(",\"stop_price\":").Append(update.StopPrice > 0 ? Number(update.StopPrice) : "null");
            AppendNullableString(json, "oco", order.Oco);
            AppendString(json, "time", Timestamp(update.Time));
            json.Append("}");
        }

        private static void AppendExecutionUpdate(StringBuilder json, ExecutionEventArgs update)
        {
            Execution execution = update.Execution;
            json.Append("{");
            json.Append("\"execution_id\":\"").Append(JsonEscape(execution.ExecutionId ?? "")).Append("\"");
            AppendString(json, "name", execution.Name ?? "");
            AppendString(json, "order_id", execution.OrderId ?? "");
            AppendString(json, "side", update.MarketPosition == MarketPosition.Long ? "buy" : "sell");
            json.Append(",\"quantity\":").Append(update.Quantity.ToString(CultureInfo.InvariantCulture));
            json.Append(",\"price\":").Append(Number(update.Price));
            json.Append(",\"commission\":").Append(Number(execution.Commission));
            AppendString(json, "time", Timestamp(update.Time));
            AppendString(json, "operation", update.Operation.ToString());
            json.Append("}");
        }

        private static void AppendString(StringBuilder json, string name, string value)
        {
            json.Append(",\"").Append(name).Append("\":\"").Append(JsonEscape(value ?? "")).Append("\"");
        }

        private static void AppendNullableString(StringBuilder json, string name, string value)
        {
            json.Append(",\"").Append(name).Append("\":");
            if (value == null)
                json.Append("null");
            else
                json.Append("\"").Append(JsonEscape(value)).Append("\"");
        }

        private static string Number(double value)
        {
            if (double.IsNaN(value) || double.IsInfinity(value))
                return "null";
            return "\"" + value.ToString("0.################", CultureInfo.InvariantCulture) + "\"";
        }

        private static string Timestamp(DateTime value)
        {
            DateTimeOffset timestamp = value.Kind == DateTimeKind.Unspecified
                ? new DateTimeOffset(DateTime.SpecifyKind(value, DateTimeKind.Local))
                : new DateTimeOffset(value);
            return timestamp.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);
        }

        private static string JsonEscape(string value)
        {
            StringBuilder escaped = new StringBuilder();
            foreach (char character in value)
            {
                switch (character)
                {
                    case '\"': escaped.Append("\\\""); break;
                    case '\\': escaped.Append("\\\\"); break;
                    case '\b': escaped.Append("\\b"); break;
                    case '\f': escaped.Append("\\f"); break;
                    case '\n': escaped.Append("\\n"); break;
                    case '\r': escaped.Append("\\r"); break;
                    case '\t': escaped.Append("\\t"); break;
                    default:
                        if (character < 0x20)
                            escaped.Append("\\u").Append(((int)character).ToString("x4", CultureInfo.InvariantCulture));
                        else
                            escaped.Append(character);
                        break;
                }
            }
            return escaped.ToString();
        }

        private static string JsonUnescape(string value)
        {
            StringBuilder result = new StringBuilder();
            for (int index = 0; index < value.Length; index++)
            {
                char character = value[index];
                if (character != '\\' || index + 1 >= value.Length)
                {
                    result.Append(character);
                    continue;
                }
                char escaped = value[++index];
                switch (escaped)
                {
                    case '\"': result.Append('\"'); break;
                    case '\\': result.Append('\\'); break;
                    case '/': result.Append('/'); break;
                    case 'b': result.Append('\b'); break;
                    case 'f': result.Append('\f'); break;
                    case 'n': result.Append('\n'); break;
                    case 'r': result.Append('\r'); break;
                    case 't': result.Append('\t'); break;
                    case 'u':
                        if (index + 4 >= value.Length)
                            throw new InvalidOperationException("invalid JSON unicode escape");
                        string hex = value.Substring(index + 1, 4);
                        result.Append((char)int.Parse(hex, NumberStyles.HexNumber, CultureInfo.InvariantCulture));
                        index += 4;
                        break;
                    default:
                        throw new InvalidOperationException("invalid JSON escape");
                }
            }
            return result.ToString();
        }

        private static string JsonStringField(string json, string name)
        {
            Match match = Regex.Match(json, "\"" + Regex.Escape(name) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"");
            return match.Success ? JsonUnescape(match.Groups[1].Value) : null;
        }

        private static int JsonIntField(string json, string name)
        {
            Match match = Regex.Match(json, "\"" + Regex.Escape(name) + "\"\\s*:\\s*(-?\\d+)");
            int value;
            return match.Success && int.TryParse(match.Groups[1].Value, out value) ? value : 0;
        }

        private static bool JsonHasField(string json, string name)
        {
            return Regex.IsMatch(json, "\"" + Regex.Escape(name) + "\"\\s*:");
        }

        private static bool JsonBooleanField(string json, string name)
        {
            return Regex.IsMatch(json, "\"" + Regex.Escape(name) + "\"\\s*:\\s*true\\b");
        }

        private void InitializeEventJournal()
        {
            if (!File.Exists(eventJournalPath))
            {
                string header = "{\"type\":\"event_stream\",\"version\":1"
                    + ",\"stream_id\":\"" + Guid.NewGuid().ToString("N") + "\""
                    + ",\"account\":\"" + JsonEscape(accountName) + "\""
                    + ",\"instrument\":\"" + JsonEscape(instrumentFullName) + "\"}";
                using (FileStream created = new FileStream(eventJournalPath, FileMode.CreateNew, FileAccess.Write, FileShare.Read))
                {
                    WriteJournalLine(created, header);
                }
            }

            string contents;
            using (StreamReader reader = new StreamReader(eventJournalPath, new UTF8Encoding(false, true)))
                contents = reader.ReadToEnd();
            if (string.IsNullOrEmpty(contents) || !contents.EndsWith("\n", StringComparison.Ordinal))
                throw new InvalidDataException("native event journal has a torn or empty tail");
            string[] lines = contents.Split('\n');
            string headerLine = lines[0];
            if (JsonStringField(headerLine, "type") != "event_stream" || JsonIntField(headerLine, "version") != 1)
                throw new InvalidDataException("native event journal header is invalid");
            streamId = JsonStringField(headerLine, "stream_id");
            if (string.IsNullOrWhiteSpace(streamId)
                || JsonStringField(headerLine, "account") != accountName
                || JsonStringField(headerLine, "instrument") != instrumentFullName)
                throw new InvalidDataException("native event journal identity does not match the configuration");

            int recoveredSequence = 0;
            for (int index = 1; index < lines.Length - 1; index++)
            {
                string line = lines[index];
                if (JsonStringField(line, "type") != "event_journal" || JsonIntField(line, "version") != 1)
                    throw new InvalidDataException("native event journal record is invalid");
                string frame = JsonStringField(line, "payload");
                string expectedHash = JsonStringField(line, "sha256");
                if (string.IsNullOrEmpty(frame) || expectedHash != Sha256(frame))
                    throw new InvalidDataException("native event journal integrity check failed");
                string kind = JsonStringField(frame, "type");
                if ((kind != "order_event" && kind != "execution_event") || JsonIntField(frame, "version") != 1)
                    throw new InvalidDataException("native event frame is invalid");
                if (JsonStringField(frame, "stream_id") != streamId
                    || JsonStringField(frame, "account") != accountName
                    || JsonStringField(frame, "instrument") != instrumentFullName)
                    throw new InvalidDataException("native event frame identity mismatch");
                int recovered = JsonIntField(frame, "sequence");
                if (recovered != recoveredSequence + 1
                    || JsonStringField(frame, "event_id") != streamId + "." + recovered.ToString(CultureInfo.InvariantCulture))
                    throw new InvalidDataException("native event journal sequence is not contiguous");
                eventFrames.Add(recovered, frame);
                recoveredSequence = recovered;
            }
            eventSequence = recoveredSequence;
            eventJournal = new FileStream(eventJournalPath, FileMode.Append, FileAccess.Write, FileShare.Read);
        }

        private void AppendNativeEvent(string kind, string payloadName, string payload)
        {
            lock (eventSync)
            {
                if (stopped)
                    return;
                if (eventStreamFault != null)
                    throw new InvalidOperationException("native event stream is blocked: " + eventStreamFault);
                if (eventJournal == null)
                    throw new InvalidOperationException("native event journal is not available");
                int nextSequence = eventSequence + 1;
                StringBuilder frame = new StringBuilder();
                frame.Append("{\"type\":\"").Append(kind).Append("\",\"version\":1");
                AppendString(frame, "stream_id", streamId);
                frame.Append(",\"sequence\":").Append(nextSequence.ToString(CultureInfo.InvariantCulture));
                AppendString(frame, "event_id", streamId + "." + nextSequence.ToString(CultureInfo.InvariantCulture));
                AppendString(frame, "account", accountName);
                AppendString(frame, "instrument", instrumentFullName);
                AppendString(frame, "captured_time", Timestamp(DateTime.UtcNow));
                frame.Append(",\"").Append(payloadName).Append("\":").Append(payload).Append("}");
                string serialized = frame.ToString();
                string record = "{\"type\":\"event_journal\",\"version\":1"
                    + ",\"payload\":\"" + JsonEscape(serialized) + "\""
                    + ",\"sha256\":\"" + Sha256(serialized) + "\"}";
                WriteJournalLine(eventJournal, record);
                eventFrames.Add(nextSequence, serialized);
                eventSequence = nextSequence;
            }
        }

        private static void WriteJournalLine(FileStream stream, string payload)
        {
            byte[] bytes = new UTF8Encoding(false).GetBytes(payload + "\n");
            stream.Write(bytes, 0, bytes.Length);
            stream.Flush(true);
        }

        private static string Sha256(string payload)
        {
            using (SHA256 sha = SHA256.Create())
            {
                byte[] hash = sha.ComputeHash(new UTF8Encoding(false).GetBytes(payload));
                StringBuilder hexadecimal = new StringBuilder(hash.Length * 2);
                foreach (byte value in hash)
                    hexadecimal.Append(value.ToString("x2", CultureInfo.InvariantCulture));
                return hexadecimal.ToString();
            }
        }

        private void RunBounded(Action action, int timeoutMilliseconds, string operation)
        {
            WaitBounded(Task.Run(action), timeoutMilliseconds, operation);
        }

        private void RunBounded(Func<Task> action, int timeoutMilliseconds, string operation)
        {
            WaitBounded(Task.Run(action), timeoutMilliseconds, operation);
        }

        private T RunBounded<T>(Func<Task<T>> action, int timeoutMilliseconds, string operation)
        {
            Task<T> task = Task.Run(action);
            WaitBounded(task, timeoutMilliseconds, operation);
            return task.GetAwaiter().GetResult();
        }

        private void WaitBounded(Task task, int timeoutMilliseconds, string operation)
        {
            if (Task.WhenAny(task, Task.Delay(timeoutMilliseconds)).GetAwaiter().GetResult() != task)
            {
                CleanupPipe();
                throw new TimeoutException(operation + " timed out");
            }
            task.GetAwaiter().GetResult();
        }

        private static async Task<string> ReadFrameAsync(NamedPipeClientStream stream, CancellationToken token)
        {
            using (MemoryStream buffer = new MemoryStream())
            {
                byte[] chunk = new byte[8192];
                while (true)
                {
                    int read = await stream.ReadAsync(chunk, 0, chunk.Length, token).ConfigureAwait(false);
                    if (read == 0)
                        throw new EndOfStreamException("named pipe closed during frame");
                    buffer.Write(chunk, 0, read);
                    if (buffer.Length > 1024 * 1024)
                        throw new InvalidDataException("named-pipe frame exceeds 1 MiB");
                    byte[] bytes = buffer.ToArray();
                    int newline = Array.IndexOf(bytes, (byte)'\n');
                    if (newline >= 0)
                        return Encoding.UTF8.GetString(bytes, 0, newline);
                }
            }
        }

        private static async Task WriteFrameAsync(NamedPipeClientStream stream, string payload, CancellationToken token)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(payload + "\n");
            if (bytes.Length > 1024 * 1024)
                throw new InvalidDataException("named-pipe frame exceeds 1 MiB");
            await stream.WriteAsync(bytes, 0, bytes.Length, token).ConfigureAwait(false);
            await stream.FlushAsync(token).ConfigureAwait(false);
        }

        private void CleanupPipe()
        {
            connected = false;
            if (pipe != null)
            {
                pipe.Dispose();
                pipe = null;
            }
        }

        private void ReportError(Exception error)
        {
            bool report;
            lock (errorSync)
            {
                DateTime now = DateTime.UtcNow;
                report = now - lastErrorReport >= TimeSpan.FromSeconds(10);
                if (report)
                    lastErrorReport = now;
            }
            if (report)
                Print("DaytraderReconciliationAddOn: " + error.Message);
        }
    }
}
