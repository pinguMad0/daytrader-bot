using System;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using NinjaTrader.Data;
using NinjaTrader.NinjaScript;

namespace NinjaTrader.NinjaScript.Indicators
{
    /// <summary>
    /// Exports real-time Level 1 bid/ask snapshots to a loopback-only consumer.
    /// This indicator contains no order-routing or account-access code.
    /// </summary>
    public class DaytraderFeedExporter : Indicator
    {
        private const int FeedPort = 39471;
        private const int SnapshotMilliseconds = 50;
        private const int HeartbeatEveryTicks = 20;

        private readonly object sync = new object();
        private UdpClient udpClient;
        private System.Threading.Timer snapshotTimer;
        private string sessionId;
        private string instrumentFullName;
        private string instrumentRoot;
        private bool initialized;
        private bool stopped = true;
        private int callbackActive;
        private int timerTicks;
        private int sequence;
        private bool dirty;
        private bool hasBid;
        private bool hasAsk;
        private double bid;
        private double ask;
        private DateTime bidTime;
        private DateTime askTime;
        private DateTime lastErrorReport = DateTime.MinValue;

        protected override void OnStateChange()
        {
            if (State == State.SetDefaults)
            {
                Name = "DaytraderFeedExporter";
                Description = "Read-only MNQ bid/ask exporter for the local daytrader-bot Python listener.";
                Calculate = Calculate.OnEachTick;
                IsOverlay = true;
                DrawOnPricePanel = false;
                DisplayInDataBox = false;
                PaintPriceMarkers = false;
            }
            else if (State == State.DataLoaded)
            {
                InitializeExporter();
            }
            else if (State == State.Realtime)
            {
                StartSnapshots();
            }
            else if (State == State.Terminated)
            {
                StopExporter();
            }
        }

        protected override void OnBarUpdate()
        {
            // This is an event-driven, data-only indicator. No bar processing is required.
        }

        protected override void OnMarketData(MarketDataEventArgs marketDataUpdate)
        {
            if (State != State.Realtime)
                return;

            bool isBid = marketDataUpdate.MarketDataType == MarketDataType.Bid;
            bool isAsk = marketDataUpdate.MarketDataType == MarketDataType.Ask;
            if (!isBid && !isAsk)
                return;

            // Keep this callback lightweight: cache primitives only. UDP work happens on the timer.
            lock (sync)
            {
                if (stopped || !initialized)
                    return;

                bool valid = marketDataUpdate.Price > 0 && marketDataUpdate.Time != DateTime.MinValue;
                if (isBid)
                {
                    bid = marketDataUpdate.Price;
                    bidTime = marketDataUpdate.Time;
                    hasBid = valid;
                }
                else
                {
                    ask = marketDataUpdate.Price;
                    askTime = marketDataUpdate.Time;
                    hasAsk = valid;
                }
                dirty = true;
            }
        }

        private void InitializeExporter()
        {
            try
            {
                string fullName = Instrument.FullName;
                string root = Instrument.MasterInstrument.Name;
                UdpClient client = new UdpClient(AddressFamily.InterNetwork);
                client.Connect(IPAddress.Loopback, FeedPort);

                lock (sync)
                {
                    instrumentFullName = fullName;
                    instrumentRoot = root;
                    sessionId = Guid.NewGuid().ToString("N");
                    sequence = 0;
                    timerTicks = 0;
                    dirty = false;
                    hasBid = false;
                    hasAsk = false;
                    udpClient = client;
                    initialized = true;
                    stopped = false;
                }
            }
            catch (Exception ex)
            {
                ReportError(ex);
            }
        }

        private void StartSnapshots()
        {
            lock (sync)
            {
                if (!initialized || stopped || snapshotTimer != null)
                    return;

                snapshotTimer = new System.Threading.Timer(
                    SendSnapshot,
                    null,
                    SnapshotMilliseconds,
                    SnapshotMilliseconds);
            }
        }

        private void StopExporter()
        {
            System.Threading.Timer timerToDispose;
            UdpClient clientToDispose;
            lock (sync)
            {
                stopped = true;
                initialized = false;
                timerToDispose = snapshotTimer;
                snapshotTimer = null;
                clientToDispose = udpClient;
                udpClient = null;
            }

            if (timerToDispose != null)
            {
                using (ManualResetEvent timerStopped = new ManualResetEvent(false))
                {
                    // Wait outside sync so an active callback can finish before the socket is disposed.
                    timerToDispose.Dispose(timerStopped);
                    timerStopped.WaitOne();
                }
            }
            if (clientToDispose != null)
                clientToDispose.Dispose();
        }

        private void SendSnapshot(object state)
        {
            if (Interlocked.Exchange(ref callbackActive, 1) == 1)
                return;

            try
            {
                bool sendHeartbeat = false;
                bool sendQuote = false;
                int nextSequence = 0;
                double snapshotBid = 0;
                double snapshotAsk = 0;
                DateTime snapshotBidTime = DateTime.MinValue;
                DateTime snapshotAskTime = DateTime.MinValue;
                string snapshotSession;
                string snapshotInstrument;
                string snapshotRoot;

                lock (sync)
                {
                    if (stopped || !initialized)
                        return;

                    snapshotSession = sessionId;
                    snapshotInstrument = instrumentFullName;
                    snapshotRoot = instrumentRoot;
                    timerTicks++;
                    if (timerTicks >= HeartbeatEveryTicks)
                    {
                        timerTicks = 0;
                        sendHeartbeat = true;
                    }

                    if (dirty && hasBid && hasAsk)
                    {
                        sendQuote = true;
                        nextSequence = sequence + 1;
                        snapshotBid = bid;
                        snapshotAsk = ask;
                        snapshotBidTime = bidTime;
                        snapshotAskTime = askTime;
                        dirty = false;
                    }
                }

                if (sendQuote)
                {
                    string payload = BuildQuote(
                        snapshotSession,
                        snapshotInstrument,
                        snapshotRoot,
                        nextSequence,
                        snapshotBid,
                        snapshotAsk,
                        snapshotBidTime,
                        snapshotAskTime);
                    if (SendPayload(payload))
                    {
                        lock (sync)
                        {
                            if (!stopped)
                                sequence = nextSequence;
                        }
                    }
                    else
                    {
                        lock (sync)
                            dirty = true;
                    }
                }

                if (sendHeartbeat)
                    SendPayload(BuildHeartbeat(snapshotSession, snapshotInstrument, snapshotRoot));
            }
            finally
            {
                Interlocked.Exchange(ref callbackActive, 0);
            }
        }

        private bool SendPayload(string payload)
        {
            try
            {
                UdpClient client;
                lock (sync)
                {
                    if (stopped || !initialized)
                        return false;
                    client = udpClient;
                }

                byte[] bytes = Encoding.UTF8.GetBytes(payload);
                client.Send(bytes, bytes.Length);
                return true;
            }
            catch (Exception ex)
            {
                ReportError(ex);
                return false;
            }
        }

        private static string BuildQuote(
            string session,
            string instrument,
            string root,
            int quoteSequence,
            double quoteBid,
            double quoteAsk,
            DateTime quoteBidTime,
            DateTime quoteAskTime)
        {
            DateTime eventTime = quoteBidTime <= quoteAskTime ? quoteBidTime : quoteAskTime;
            return "{\"type\":\"quote\",\"version\":1"
                + ",\"session\":\"" + JsonEscape(session) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrument) + "\""
                + ",\"root\":\"" + JsonEscape(root) + "\""
                + ",\"sequence\":" + quoteSequence.ToString(CultureInfo.InvariantCulture)
                + ",\"bid\":\"" + Number(quoteBid) + "\""
                + ",\"ask\":\"" + Number(quoteAsk) + "\""
                + ",\"event_time\":\"" + Timestamp(eventTime) + "\""
                + ",\"bid_time\":\"" + Timestamp(quoteBidTime) + "\""
                + ",\"ask_time\":\"" + Timestamp(quoteAskTime) + "\""
                + ",\"exported_time\":\"" + Timestamp(DateTimeOffset.UtcNow) + "\"}";
        }

        private static string BuildHeartbeat(string session, string instrument, string root)
        {
            string now = Timestamp(DateTimeOffset.UtcNow);
            return "{\"type\":\"heartbeat\",\"version\":1"
                + ",\"session\":\"" + JsonEscape(session) + "\""
                + ",\"instrument\":\"" + JsonEscape(instrument) + "\""
                + ",\"root\":\"" + JsonEscape(root) + "\""
                + ",\"event_time\":\"" + now + "\""
                + ",\"exported_time\":\"" + now + "\"}";
        }

        private static string Number(double value)
        {
            return value.ToString("0.################", CultureInfo.InvariantCulture);
        }

        private static string Timestamp(DateTime value)
        {
            DateTimeOffset timestamp = value.Kind == DateTimeKind.Unspecified
                ? new DateTimeOffset(DateTime.SpecifyKind(value, DateTimeKind.Local))
                : new DateTimeOffset(value);
            return Timestamp(timestamp.ToUniversalTime());
        }

        private static string Timestamp(DateTimeOffset value)
        {
            return value.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);
        }

        private static string JsonEscape(string value)
        {
            return value.Replace("\\", "\\\\")
                .Replace("\"", "\\\"")
                .Replace("\r", "\\r")
                .Replace("\n", "\\n")
                .Replace("\t", "\\t");
        }

        private void ReportError(Exception error)
        {
            bool report;
            lock (sync)
            {
                DateTime now = DateTime.UtcNow;
                report = now - lastErrorReport >= TimeSpan.FromSeconds(10);
                if (report)
                    lastErrorReport = now;
            }
            if (report)
                Print("DaytraderFeedExporter: " + error.Message);
        }
    }
}
