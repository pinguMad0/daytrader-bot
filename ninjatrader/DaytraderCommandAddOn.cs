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
    /// Separate, opt-in command transport. All execution and routing switches default to off.
    /// Receipts attest adapter handling only; native order/execution events remain authoritative.
    /// </summary>
    public class DaytraderCommandAddOn : AddOnBase
    {
        private readonly object sync = new object();
        private readonly Dictionary<string, string> receipts = new Dictionary<string, string>();
        private Account account;
        private Instrument instrument;
        private string accountName;
        private string instrumentName;
        private string vendorInstrumentName;
        private string pipeName;
        private string atmTemplate;
        private int runEpoch;
        private bool enabled;
        private bool allowOrderRouting;
        private bool operatorArmed;
        private bool stopped = true;
        private string receiptJournalPath;
        private string errorJournalPath;
        private NamedPipeClientStream pipe;
        private CancellationTokenSource cancellation;
        private Task worker;
        private string operationStage = "idle";
        private DateTime lastErrorReport = DateTime.MinValue;

        [NinjaScriptProperty]
        [System.ComponentModel.DisplayName("Configuration file name")]
        [System.ComponentModel.Description("Local JSON file in the Custom AddOns folder.")]
        public string ConfigFileName { get; set; }

        protected override void OnStateChange()
        {
            if (State == State.SetDefaults)
            {
                Name = "DaytraderCommandAddOn";
                Description = "Opt-in local command transport; disabled by default.";
                ConfigFileName = "DaytraderCommandAddOn.json";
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
            enabled = false;
            allowOrderRouting = false;
            operatorArmed = false;
            runEpoch = 1;
            pipeName = "daytrader-command";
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
                accountName = JsonStringField(config, "account");
                instrumentName = JsonStringField(config, "instrument");
                vendorInstrumentName = JsonStringField(config, "vendor_instrument");
                atmTemplate = JsonStringField(config, "atm_template");
                string configuredPipe = JsonStringField(config, "pipe_name");
                if (!string.IsNullOrWhiteSpace(configuredPipe))
                    pipeName = configuredPipe;
                int configuredEpoch = JsonIntField(config, "run_epoch");
                if (configuredEpoch > 0)
                    runEpoch = configuredEpoch;
                enabled = JsonBooleanField(config, "enabled");
                allowOrderRouting = JsonBooleanField(config, "allow_order_routing");
                operatorArmed = JsonBooleanField(config, "operator_armed");
            }
            if (!enabled)
            {
                Print("DaytraderCommandAddOn: disabled by local configuration; no command connection or order routing.");
                return;
            }
            if (string.IsNullOrWhiteSpace(accountName)
                || string.IsNullOrWhiteSpace(instrumentName)
                || string.IsNullOrWhiteSpace(vendorInstrumentName)
                || string.IsNullOrWhiteSpace(pipeName)
                || runEpoch <= 0)
            {
                Print("DaytraderCommandAddOn: invalid enabled configuration; transport remains stopped.");
                return;
            }

            lock (Account.All)
                account = Account.All.FirstOrDefault(a => a.Name == accountName);
            instrument = Instrument.GetInstrument(vendorInstrumentName, true);
            if (account == null || instrument == null)
            {
                Print("DaytraderCommandAddOn: configured account or instrument was not found; transport remains stopped.");
                return;
            }
            if ((allowOrderRouting || operatorArmed) && string.IsNullOrWhiteSpace(atmTemplate))
            {
                Print("DaytraderCommandAddOn: an explicit ATM template is required before routing; transport remains stopped.");
                return;
            }

            receiptJournalPath = Path.Combine(addOnDirectory, "DaytraderCommandAddOn.receipts.jsonl");
            errorJournalPath = Path.Combine(addOnDirectory, "DaytraderCommandAddOn.errors.jsonl");
            try
            {
                LoadReceipts();
            }
            catch (Exception)
            {
                Print("DaytraderCommandAddOn: receipt journal validation failed; transport remains stopped.");
                return;
            }

            cancellation = new CancellationTokenSource();
            stopped = false;
            worker = Task.Run((Action)CommandLoop);
            Print("DaytraderCommandAddOn: command transport enabled; order routing remains "
                + ((allowOrderRouting && operatorArmed) ? "operator-armed" : "disabled"));
        }

        private void Stop()
        {
            lock (sync)
            {
                stopped = true;
                if (cancellation != null)
                    cancellation.Cancel();
                CleanupPipe();
            }
            if (worker != null)
            {
                try
                {
                    worker.Wait(2000);
                }
                catch (Exception)
                {
                    Print("DaytraderCommandAddOn: command worker did not stop cleanly.");
                }
                worker = null;
            }
            if (cancellation != null)
            {
                cancellation.Dispose();
                cancellation = null;
            }
        }

        private void CommandLoop()
        {
            while (!stopped && cancellation != null && !cancellation.IsCancellationRequested)
            {
                try
                {
                    operationStage = "connect";
                    EnsureConnected();
                    while (!stopped && pipe != null && pipe.IsConnected)
                    {
                        operationStage = "read_frame";
                        string frame = ReadFrameAsync(pipe, cancellation.Token).GetAwaiter().GetResult();
                        operationStage = "validate_frame";
                        string operation = JsonStringField(frame, "operation");
                        if (JsonIntField(frame, "version") != 1)
                            throw new InvalidOperationException("unsupported command protocol");
                        RequireBinding(frame);
                        string response;
                        if (operation == "probe")
                        {
                            operationStage = "probe";
                            response = BuildProbeResult(frame);
                        }
                        else if (operation == "submit")
                            response = SubmitCommand(frame);
                        else
                            throw new InvalidOperationException("unsupported command operation");
                        operationStage = "write_response";
                        WriteFrameAsync(pipe, response, cancellation.Token).GetAwaiter().GetResult();
                    }
                }
                catch (Exception ex)
                {
                    if (!stopped && cancellation != null && !cancellation.IsCancellationRequested)
                        ReportError(ex);
                    lock (sync)
                        CleanupPipe();
                    try
                    {
                        Task.Delay(1000, cancellation.Token).Wait();
                    }
                    catch (Exception)
                    {
                        return;
                    }
                }
            }
        }

        private void EnsureConnected()
        {
            if (pipe != null && pipe.IsConnected)
                return;
            pipe = new NamedPipeClientStream(".", pipeName, PipeDirection.InOut, PipeOptions.Asynchronous);
            pipe.Connect(1000);
            string hello = ReadFrameAsync(pipe, cancellation.Token).GetAwaiter().GetResult();
            if (JsonStringField(hello, "type") != "hello"
                || JsonIntField(hello, "version") != 1
                || JsonStringField(hello, "role") != "command"
                || JsonStringField(hello, "account") != accountName
                || JsonStringField(hello, "instrument") != instrumentName
                || JsonIntField(hello, "run_epoch") != runEpoch)
                throw new InvalidOperationException("invalid command hello");
            string handshake = "{\"type\":\"handshake\",\"version\":1"
                + ",\"account\":\"" + JsonEscape(accountName) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrumentName) + "\""
                + ",\"run_epoch\":" + runEpoch.ToString(CultureInfo.InvariantCulture) + "}";
            WriteFrameAsync(pipe, handshake, cancellation.Token).GetAwaiter().GetResult();
        }

        private void RequireBinding(string frame)
        {
            if (JsonStringField(frame, "account_alias") != accountName
                || JsonStringField(frame, "instrument") != instrumentName
                || JsonIntField(frame, "run_epoch") != runEpoch)
                throw new InvalidOperationException("command binding mismatch");
        }

        private string BuildProbeResult(string frame)
        {
            string commandId = JsonStringField(frame, "command_id");
            string expectedHash = JsonStringField(frame, "payload_hash");
            string receipt;
            bool found = receipts.TryGetValue(commandId, out receipt);
            if (found && JsonStringField(receipt, "payload_hash") != expectedHash)
                throw new InvalidOperationException("probe conflicts with durable command identity");
            return "{\"version\":1,\"kind\":\"probe_result\""
                + ",\"status\":\"" + (found ? "found" : "not_found") + "\""
                + ",\"command_id\":\"" + JsonEscape(commandId) + "\""
                + ",\"payload_hash\":\"" + JsonEscape(expectedHash) + "\""
                + ",\"account_alias\":\"" + JsonEscape(accountName) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrumentName) + "\""
                + ",\"run_epoch\":" + runEpoch.ToString(CultureInfo.InvariantCulture)
                + ",\"receipt\":" + (found ? receipt : "null") + "}";
        }

        private string SubmitCommand(string frame)
        {
            operationStage = "submit_validate_routing";
            if (!allowOrderRouting || !operatorArmed)
                throw new InvalidOperationException("order routing is not explicitly armed");
            string commandId = JsonStringField(frame, "command_id");
            string expectedHash = JsonStringField(frame, "payload_hash");
            string existing;
            if (receipts.TryGetValue(commandId, out existing))
            {
                if (JsonStringField(existing, "payload_hash") != expectedHash)
                    throw new InvalidOperationException("command identity reuse with different content");
                return existing;
            }

            operationStage = "submit_validate_command";
            string payload = JsonStringField(frame, "payload");
            if (string.IsNullOrEmpty(payload) || Sha256(payload) != expectedHash)
                throw new InvalidOperationException("command payload hash mismatch");
            string orderPayload = payload;
            if (JsonStringField(orderPayload, "leg") != "entry"
                || JsonStringField(orderPayload, "order_type") != "limit"
                || JsonIntField(orderPayload, "quantity") != 1)
                throw new InvalidOperationException("only quantity-one Limit entry commands are supported");
            double limitPrice = JsonDoubleField(orderPayload, "limit_price");
            if (limitPrice <= 0 || !Regex.IsMatch(orderPayload, "\"stop_price\"\\s*:\\s*null")
                || !Regex.IsMatch(orderPayload, "\"oco\"\\s*:\\s*null"))
                throw new InvalidOperationException("invalid entry price cap or bracket terms");

            OrderAction action = JsonStringField(orderPayload, "side") == "buy"
                ? OrderAction.Buy
                : OrderAction.SellShort;
            TimeInForce tif = JsonStringField(orderPayload, "time_in_force") == "gtc"
                ? TimeInForce.Gtc
                : TimeInForce.Ioc;
            string orderName = JsonStringField(orderPayload, "client_order_id");
            Action startAtm = () =>
            {
                operationStage = "submit_create_order";
                Order order = account.CreateOrder(
                    instrument,
                    action,
                    OrderType.Limit,
                    OrderEntry.Manual,
                    tif,
                    1,
                    limitPrice,
                    0.0,
                    string.Empty,
                    orderName,
                    DateTime.MaxValue,
                    null);
                operationStage = "submit_start_atm";
                NinjaTrader.NinjaScript.AtmStrategy.StartAtmStrategy(atmTemplate, order);
            };
            if (Core.Globals.RandomDispatcher.CheckAccess())
                startAtm();
            else
                Core.Globals.RandomDispatcher.InvokeAsync(startAtm).Wait();

            operationStage = "submit_build_receipt";
            string receipt = "{\"version\":1,\"kind\":\"command_receipt\",\"status\":\"accepted\""
                + ",\"command_id\":\"" + JsonEscape(commandId) + "\""
                + ",\"payload_hash\":\"" + JsonEscape(expectedHash) + "\""
                + ",\"account_alias\":\"" + JsonEscape(accountName) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrumentName) + "\""
                + ",\"run_epoch\":" + runEpoch.ToString(CultureInfo.InvariantCulture) + "}";
            operationStage = "submit_append_receipt";
            AppendReceipt(receipt);
            operationStage = "submit_cache_receipt";
            receipts.Add(commandId, receipt);
            return receipt;
        }

        private void LoadReceipts()
        {
            if (!File.Exists(receiptJournalPath))
                return;
            string contents = File.ReadAllText(receiptJournalPath);
            if (contents.Length > 0 && !contents.EndsWith("\n", StringComparison.Ordinal))
                throw new InvalidDataException("receipt journal has a torn tail");
            string[] lines = contents.Split('\n');
            foreach (string line in lines)
            {
                if (string.IsNullOrWhiteSpace(line))
                    continue;
                if (JsonStringField(line, "kind") != "command_receipt"
                    || JsonStringField(line, "status") != "accepted"
                    || JsonIntField(line, "version") != 1
                    || JsonStringField(line, "account_alias") != accountName
                    || JsonStringField(line, "instrument") != instrumentName
                    || JsonIntField(line, "run_epoch") != runEpoch)
                    throw new InvalidDataException("invalid receipt journal identity");
                string commandId = JsonStringField(line, "command_id");
                string existing;
                if (receipts.TryGetValue(commandId, out existing) && existing != line)
                    throw new InvalidDataException("conflicting receipt journal identity");
                receipts[commandId] = line;
            }
        }

        private void AppendReceipt(string receipt)
        {
            using (FileStream journal = new FileStream(
                receiptJournalPath,
                FileMode.Append,
                FileAccess.Write,
                FileShare.Read))
            {
                byte[] bytes = new UTF8Encoding(false).GetBytes(receipt + "\n");
                journal.Write(bytes, 0, bytes.Length);
                journal.Flush(true);
            }
        }

        private void CleanupPipe()
        {
            if (pipe != null)
            {
                pipe.Dispose();
                pipe = null;
            }
        }

        private void ReportError(Exception error)
        {
            try
            {
                string detail = error.Message;
                if (!string.IsNullOrEmpty(accountName))
                    detail = detail.Replace(accountName, "<account>");
                string frame = "{\"time\":\"" + DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture) + "\""
                    + ",\"stage\":\"" + JsonEscape(operationStage) + "\""
                    + ",\"error_type\":\"" + JsonEscape(error.GetType().FullName) + "\""
                    + ",\"detail\":\"" + JsonEscape(detail) + "\"}\n";
                File.AppendAllText(errorJournalPath, frame, new UTF8Encoding(false));
            }
            catch (Exception)
            {
                // Error reporting must never create another command failure.
            }
            if ((DateTime.UtcNow - lastErrorReport).TotalSeconds < 10)
                return;
            lastErrorReport = DateTime.UtcNow;
            Print("DaytraderCommandAddOn: command transport failure (" + error.GetType().Name + ").");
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

        private static double JsonDoubleField(string json, string name)
        {
            double value;
            string quoted = JsonStringField(json, name);
            if (quoted != null)
                return double.TryParse(quoted, NumberStyles.Float, CultureInfo.InvariantCulture, out value)
                    ? value
                    : 0.0;
            Match match = Regex.Match(
                json,
                "\"" + Regex.Escape(name) + "\"\\s*:\\s*(-?\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)");
            return match.Success && double.TryParse(
                match.Groups[1].Value,
                NumberStyles.Float,
                CultureInfo.InvariantCulture,
                out value)
                ? value
                : 0.0;
        }

        private static bool JsonBooleanField(string json, string name)
        {
            return Regex.IsMatch(json, "\"" + Regex.Escape(name) + "\"\\s*:\\s*true\\b");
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
    }
}
