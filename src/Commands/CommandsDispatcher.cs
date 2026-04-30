using codecrafters_redis.src.PubSub;
using codecrafters_redis.src.Resp;
using codecrafters_redis.src.Server;
using System.Globalization;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace codecrafters_redis.src.Commands
{
    // Routes incoming Redis commands to their handler methods.
    // One instance is shared across all client connections.
    // All mutable state lives in the injected managers; this class is itself stateless.
    // Routes incoming Redis commands to their handler methods.
    // One instance is shared across all client connections.
    // All mutable state lives in the injected managers; this class is itself stateless.
    public class CommandDispatcher
    {
        private readonly ServerConfig _config;
        private readonly DataStore _store;
        private readonly ReplicationManager _repl;
        private readonly PubSubManager _pubSub;

        // Mutable password — can be changed at runtime via ACL SETUSER
        private string _password;

        // Returns true if a password is currently required (i.e. was set via config or ACL SETUSER).
        // ClientHandler uses this at connection time because _config.Password reflects only the
        // startup value and is stale after a runtime ACL SETUSER call.
        public bool HasPassword => !string.IsNullOrEmpty(_password);

        public CommandDispatcher(
            ServerConfig config,
            DataStore store,
            ReplicationManager repl,
            PubSubManager pubSub)
        {
            _config = config;
            _store = store;
            _repl = repl;
            _pubSub = pubSub;
            _password = config.Password;
        }

        // ── Entry point ──────────────────────────────────────────────────────────

        // Dispatches a single command and returns the RESP-encoded response.
        // clientState holds all per-connection mutable state (MULTI queue, auth flag, etc.)
        public string Dispatch(string[] args, string command, Socket? client, ClientState state)
        {
            const string allowedInSubscribeMode =
                "SUBSCRIBE|PSUBSCRIBE|UNSUBSCRIBE|PUNSUBSCRIBE|PING|QUIT";

            if (state.IsSubscribeMode && !allowedInSubscribeMode.Contains(command))
                return RespBuilder.Error(
                    $"Can't execute '{command}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");

            // Queue the command if we are inside a MULTI block (except EXEC/DISCARD/MULTI itself)
            if (state.IsMultiActive && command is not ("EXEC" or "DISCARD" or "MULTI" or "WATCH"))
            {
                state.CommandQueue.Enqueue(args);
                return RespBuilder.SimpleString("QUEUED");
            }

            return command switch
            {
                "PING" => state.IsSubscribeMode
                                   ? RespBuilder.Array("pong", "")
                                   : RespBuilder.SimpleString("PONG"),
                "ECHO" => RespBuilder.BulkString(args[4]),
                "AUTH" => HandleAuth(args, state),
                "ACL" => HandleAcl(args),
                "GET" => HandleGet(args),
                "SET" => HandleSet(args, client, state),
                "INCR" => HandleIncr(args),
                "RPUSH" => HandleRPush(args),
                "LPUSH" => HandleLPush(args),
                "LRANGE" => HandleLRange(args),
                "LLEN" => HandleLLen(args),
                "LPOP" => HandleLPop(args),
                "BLPOP" => HandleBLPop(args),
                "TYPE" => RespBuilder.SimpleString(_store.TypeOf(args[4])),
                "XADD" => HandleXAdd(args),
                "XRANGE" => HandleXRange(args),
                "XREAD" => HandleXRead(args),
                "MULTI" => HandleMulti(state),
                "EXEC" => HandleExec(args, client, state),
                "DISCARD" => HandleDiscard(state),
                "WATCH" => HandleWatch(args, client, state),
                "UNWATCH" => HandleUnwatch(),
                "INFO" => HandleInfo(args),
                "REPLCONF" => RespBuilder.SimpleString("OK"),
                "PSYNC" => RespBuilder.SimpleString($"FULLRESYNC {_config.MasterReplId} 0"),
                "WAIT" => HandleWait(args),
                "CONFIG" => HandleConfig(args),
                "KEYS" => HandleKeys(args),
                "SUBSCRIBE" => HandleSubscribe(args, client, state),
                "UNSUBSCRIBE" => HandleUnsubscribe(args, client, state),
                "PUBLISH" => HandlePublish(args),
                "ZADD" => HandleZAdd(args),
                "ZRANK" => HandleZRank(args),
                "ZRANGE" => HandleZRange(args),
                "ZCARD" => HandleZCard(args),
                "ZSCORE" => HandleZScore(args),
                "ZREM" => HandleZRem(args),
                "GEOADD" => HandleGeoAdd(args),
                "GEOPOS" => HandleGeoPos(args),
                "GEODIST" => HandleGeoDist(args),
                "GEOSEARCH" => HandleGeoSearch(args),
                _ => RespBuilder.Error("unknown command")
            };
        }

        // ── AUTH / ACL ───────────────────────────────────────────────────────────

        private string HandleAuth(string[] args, ClientState state)
        {
            string inputPassword = args[6]; // AUTH <username> <password>
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(inputPassword));
            string hashed = Convert.ToHexString(hash).ToLowerInvariant();

            if (hashed != _password)
            {
                state.IsAuthenticated = false;
                return RespBuilder.WrongPassError("invalid username-password pair or user is disabled.");
            }

            state.IsAuthenticated = true;
            return RespBuilder.SimpleString("OK");
        }

        private string HandleAcl(string[] args)
        {
            string sub = args[4].ToUpper();

            if (sub == "WHOAMI")
                return RespBuilder.BulkString("default");

            if (sub == "GETUSER")
            {
                IEnumerable<string> Items()
                {
                    yield return RespBuilder.BulkString("flags");
                    yield return string.IsNullOrEmpty(_password)
                        ? RespBuilder.Array("nopass")
                        : RespBuilder.Array();
                    yield return RespBuilder.BulkString("passwords");
                    yield return string.IsNullOrEmpty(_password)
                        ? RespBuilder.Array()
                        : RespBuilder.Array(_password);
                }
                return RespBuilder.ArrayRaw(Items());
            }

            if (sub == "SETUSER" && args.Length > 8)
            {
                string rule = args[8];
                if (rule.Equals("ON", StringComparison.OrdinalIgnoreCase)) { _password = string.Empty; return RespBuilder.SimpleString("OK"); }
                if (rule.Equals("OFF", StringComparison.OrdinalIgnoreCase)) { _password = "disabled"; return RespBuilder.SimpleString("OK"); }
                if (rule.StartsWith(">"))
                {
                    var h = SHA256.HashData(Encoding.UTF8.GetBytes(rule[1..]));
                    _password = Convert.ToHexString(h).ToLowerInvariant();
                    return RespBuilder.SimpleString("OK");
                }
            }

            return RespBuilder.Error("ACL command not fully implemented");
        }

        // ── GET / SET / INCR ─────────────────────────────────────────────────────

        private string HandleGet(string[] args)
        {
            string? val = _store.Get(args[4]);
            return val != null ? RespBuilder.BulkString(val) : RespBuilder.NullBulkString();
        }

        private string HandleSet(string[] args, Socket? client, ClientState state)
        {
            DateTime expiry = DateTime.MaxValue;

            if (args.Length > 8 && args[8].ToUpper() is "EX" or "PX")
            {
                int delay = int.Parse(args[10]);
                if (args[8].ToUpper() == "EX") delay *= 1000;
                expiry = DateTime.Now.AddMilliseconds(delay);
            }

            _store.Set(args[4], args[6], expiry, client);

            if (_config.Role == "master")
                _repl.PropagateToReplicas(args);

            return RespBuilder.SimpleString("OK");
        }

        private string HandleIncr(string[] args)
        {
            var (ok, value, error) = _store.Incr(args[4]);
            return ok ? RespBuilder.Integer(value) : RespBuilder.Error(error!);
        }

        // ── Lists ─────────────────────────────────────────────────────────────────

        private string HandleRPush(string[] args)
        {
            var values = args.Skip(6).Where((_, i) => i % 2 == 0);
            return RespBuilder.Integer(_store.RPush(args[4], values));
        }

        private string HandleLPush(string[] args)
        {
            var values = args.Skip(6).Where((_, i) => i % 2 == 0);
            return RespBuilder.Integer(_store.LPush(args[4], values));
        }

        private string HandleLLen(string[] args) =>
            RespBuilder.Integer(_store.LLen(args[4]));

        private string HandleLRange(string[] args)
        {
            int start = int.Parse(args[6]);
            int stop = int.Parse(args[8]);
            var items = _store.LRange(args[4], start, stop);
            return RespBuilder.ArrayRaw(items.Select(RespBuilder.BulkString));
        }

        private string HandleLPop(string[] args)
        {
            int count = args.Length > 6 ? int.Parse(args[6]) : 1;
            var items = _store.LPop(args[4], count);
            if (items == null) return RespBuilder.NullBulkString();
            return items.Count > 1
                ? RespBuilder.ArrayRaw(items.Select(RespBuilder.BulkString))
                : RespBuilder.BulkString(items[0]);
        }

        private string HandleBLPop(string[] args)
        {
            double timeout = args.Length > 6
                ? double.Parse(args[6], CultureInfo.InvariantCulture)
                : 0;
            var result = _store.BLPop(args[4], timeout);
            if (result == null) return RespBuilder.NullArray();
            return $"*2\r\n{RespBuilder.BulkString(result.Value.ListName)}{RespBuilder.BulkString(result.Value.Value)}";
        }

        // ── Streams ───────────────────────────────────────────────────────────────

        private string HandleXAdd(string[] args)
        {
            string key = args[4];
            string entryId = args[6];

            // Collect field-value pairs starting at args[8]
            var fields = args.Skip(8).Where((_, i) => i % 2 == 0).ToList();
            var (ok, result) = _store.XAdd(key, entryId, fields);
            return ok ? RespBuilder.BulkString(result) : RespBuilder.Error(result);
        }

        private string HandleXRange(string[] args)
        {
            var entries = _store.XRange(args[4], args[6], args[8]);
            if (entries.Count == 0) return RespBuilder.EmptyArray();

            var blocks = entries.Select(e =>
            {
                string fields = RespBuilder.ArrayRaw(e.Fields.Select(RespBuilder.BulkString));
                return $"*2\r\n{RespBuilder.BulkString(e.Id)}{fields}";
            });
            return RespBuilder.ArrayRaw(blocks);
        }

        private string HandleXRead(string[] args)
        {
            string param = args[4].ToUpper();

            if (param == "BLOCK")
            {
                double timeoutMs = double.Parse(args[6], CultureInfo.InvariantCulture);
                string streamKey = args[10];
                string afterId = args[12];

                var result = _store.XReadBlock(streamKey, afterId, timeoutMs);
                if (result == null) return RespBuilder.NullArray();

                string fields = RespBuilder.ArrayRaw(result.Value.Fields.Select(RespBuilder.BulkString));
                string entryBlock = $"*2\r\n{RespBuilder.BulkString(result.Value.Id)}{fields}";
                return $"*1\r\n*2\r\n{RespBuilder.BulkString(streamKey)}*1\r\n{entryBlock}";
            }

            // XREAD STREAMS key1 [key2...] id1 [id2...]
            var streamKeys = new List<string>();
            var afterIds = new List<string>();

            if (args.Length > 8)
            {
                // Multiple streams: collect keys until the first ID-like token
                int i = 6;
                while (i < args.Length && !args[i].Contains('-'))
                {
                    streamKeys.Add(args[i]);
                    i += 2;
                }
                while (i < args.Length)
                {
                    afterIds.Add(args[i]);
                    i += 2;
                }
            }
            else
            {
                streamKeys.Add(args[6]);
                afterIds.Add(args[8]);
            }

            var queryResults = new List<string>();
            for (int idx = 0; idx < streamKeys.Count; idx++)
            {
                string key = streamKeys[idx];
                string after = afterIds[idx];

                var entry = _store.XReadOne(key, after);
                if (entry == null) return RespBuilder.EmptyArray();

                string fields = RespBuilder.ArrayRaw(entry.Value.Fields.Select(RespBuilder.BulkString));
                string entryBlock = $"*2\r\n{RespBuilder.BulkString(entry.Value.Id)}{fields}";
                queryResults.Add($"*2\r\n{RespBuilder.BulkString(key)}*1\r\n{entryBlock}");
            }

            return RespBuilder.ArrayRaw(queryResults);
        }

        // ── MULTI / EXEC / DISCARD / WATCH ────────────────────────────────────────

        private string HandleMulti(ClientState state)
        {
            state.IsMultiActive = true;
            return RespBuilder.SimpleString("OK");
        }

        private string HandleExec(string[] args, Socket? client, ClientState state)
        {
            if (!state.IsMultiActive)
                return RespBuilder.Error("EXEC without MULTI");

            state.IsMultiActive = false;

            if (state.CommandQueue.Count == 0)
                return RespBuilder.EmptyArray();

            // If any watched key was modified by another client, abort the transaction
            if (client != null && _store.WatchedKeys.TryGetValue(client, out var watched))
            {
                foreach (string key in watched)
                {
                    if (_store.WatchedState.TryGetValue(key, out bool dirty) && dirty)
                    {
                        state.CommandQueue.Clear();
                        _store.WatchedKeys.Clear();
                        _store.WatchedState.Clear();
                        return RespBuilder.NullArray();
                    }
                }
            }

            _store.WatchedKeys.Clear();
            _store.WatchedState.Clear();

            // Execute all queued commands and collect their responses
            var responses = new List<string>();
            while (state.CommandQueue.Count > 0)
            {
                string[] qArgs = state.CommandQueue.Dequeue();
                string qCommand = qArgs[2].ToUpper();
                responses.Add(Dispatch(qArgs, qCommand, client, state));
            }

            return RespBuilder.ArrayRaw(responses);
        }

        private string HandleDiscard(ClientState state)
        {
            if (!state.IsMultiActive)
                return RespBuilder.Error("DISCARD without MULTI");

            state.IsMultiActive = false;
            state.CommandQueue.Clear();
            _store.WatchedKeys.Clear();
            _store.WatchedState.Clear();
            return RespBuilder.SimpleString("OK");
        }

        private string HandleWatch(string[] args, Socket? client, ClientState state)
        {
            if (state.IsMultiActive)
                return RespBuilder.Error("WATCH inside MULTI is not allowed");

            if (client == null) return RespBuilder.SimpleString("OK");

            // Register each key as watched for this client
            for (int i = 4; i < args.Length; i += 2)
            {
                if (!_store.WatchedKeys.ContainsKey(client))
                    _store.WatchedKeys[client] = new List<string>();
                _store.WatchedKeys[client].Add(args[i]);
                _store.WatchedState[args[i]] = false;
            }

            return RespBuilder.SimpleString("OK");
        }

        private string HandleUnwatch()
        {
            _store.WatchedKeys.Clear();
            _store.WatchedState.Clear();
            return RespBuilder.SimpleString("OK");
        }

        // ── INFO ─────────────────────────────────────────────────────────────────

        private string HandleInfo(string[] args)
        {
            string section = args.Length > 4 ? args[4] : "all";

            string replicationInfo =
                RespBuilder.BulkString($"role:{_config.Role}") +
                RespBuilder.BulkString($"master_replid:{_config.MasterReplId}") +
                RespBuilder.BulkString($"master_repl_offset:{_repl.MasterReplOffset}");

            return section switch
            {
                "replication" => RespBuilder.BulkString(replicationInfo),
                "server" => RespBuilder.BulkString(
                                    "redis_version:0.1.0\r\nredis_mode:standalone\r\nos:Unix\r\narch_bits:64\r\n"),
                _ => string.Empty
            };
        }

        // ── WAIT ─────────────────────────────────────────────────────────────────

        private string HandleWait(string[] args)
        {
            int required = int.Parse(args[4]);
            int timeoutMs = int.Parse(args[6]);
            return RespBuilder.Integer(_repl.Wait(required, timeoutMs));
        }

        // ── CONFIG ───────────────────────────────────────────────────────────────

        private string HandleConfig(string[] args)
        {
            if (args[4].ToUpper() != "GET")
                return RespBuilder.Error("unsupported CONFIG subcommand");

            return args[6].ToLower() switch
            {
                "dir" => RespBuilder.Array("dir", _config.RdbDirPath),
                "dbfilename" => RespBuilder.Array("dbfilename", _config.RdbFilename),
                "appendonly" => RespBuilder.Array("appendonly", _config.AppendOnly),
                "appenddirname" => RespBuilder.Array("appenddirname", _config.AppendDirName),
                "appendfilename" => RespBuilder.Array("appendfilename", _config.AppendFilename),
                "appendfsync" => RespBuilder.Array("appendfsync", _config.AppendFsync),
                _ => RespBuilder.Array(args[6], "")
            };
        }

        // ── KEYS ─────────────────────────────────────────────────────────────────

        private string HandleKeys(string[] args)
        {
            string pattern = args[4];
            if (string.IsNullOrEmpty(pattern)) return RespBuilder.EmptyArray();

            // Only "*" (match all) is supported; other patterns return empty
            if (pattern == "*")
                return RespBuilder.Array(_store.AllKeys().ToArray());

            return RespBuilder.Array();
        }

        // ── PubSub ───────────────────────────────────────────────────────────────

        private string HandleSubscribe(string[] args, Socket? client, ClientState state)
        {
            if (client == null) return RespBuilder.Error("no client socket");

            string channel = args[4];
            state.IsSubscribeMode = true;
            int count = _pubSub.Subscribe(channel, client);

            IEnumerable<string> Items()
            {
                yield return RespBuilder.BulkString("subscribe");
                yield return RespBuilder.BulkString(channel);
                yield return RespBuilder.Integer(count);
            }
            return RespBuilder.ArrayRaw(Items());
        }

        private string HandleUnsubscribe(string[] args, Socket? client, ClientState state)
        {
            if (client == null) return RespBuilder.Error("no client socket");

            string channel = args[4];
            int count = _pubSub.Unsubscribe(channel, client);

            IEnumerable<string> Items()
            {
                yield return RespBuilder.BulkString("unsubscribe");
                yield return RespBuilder.BulkString(channel);
                yield return RespBuilder.Integer(count);
            }
            return RespBuilder.ArrayRaw(Items());
        }

        private string HandlePublish(string[] args) =>
            RespBuilder.Integer(_pubSub.Publish(args[4], args[6]));

        // ── Sorted sets ──────────────────────────────────────────────────────────

        private string HandleZAdd(string[] args) =>
            RespBuilder.Integer(_store.ZAdd(args[4], double.Parse(args[6], CultureInfo.InvariantCulture), args[8]));

        private string HandleZRem(string[] args) =>
            RespBuilder.Integer(_store.ZRem(args[4], args[6]));

        private string HandleZScore(string[] args)
        {
            double? score = _store.ZScore(args[4], args[6]);
            return score.HasValue
                ? RespBuilder.BulkString(score.Value.ToString(CultureInfo.InvariantCulture))
                : RespBuilder.NullBulkString();
        }

        private string HandleZRank(string[] args)
        {
            int? rank = _store.ZRank(args[4], args[6]);
            return rank.HasValue ? RespBuilder.Integer(rank.Value) : RespBuilder.NullBulkString();
        }

        private string HandleZCard(string[] args) =>
            RespBuilder.Integer(_store.ZCard(args[4]));

        private string HandleZRange(string[] args) =>
            RespBuilder.ArrayRaw(
                _store.ZRange(args[4], int.Parse(args[6]), int.Parse(args[8]))
                      .Select(RespBuilder.BulkString));

        // ── Geo ───────────────────────────────────────────────────────────────────

        private string HandleGeoAdd(string[] args)
        {
            double lon = double.Parse(args[6], CultureInfo.InvariantCulture);
            double lat = double.Parse(args[8], CultureInfo.InvariantCulture);

            if (lon < -180 || lon > 180 || lat < -85.05112878 || lat > 85.05112878)
                return RespBuilder.Error($"invalid longitude,latitude pair {lon},{lat}");

            double score = EncodeGeohash(lon, lat);
            return RespBuilder.Integer(_store.ZAdd(args[4], score, args[10]));
        }

        private string HandleGeoPos(string[] args)
        {
            string key = args[4];
            var members = args.Skip(6).Where((_, i) => i % 2 == 0).ToArray();
            var scores = _store.ZScoresForKey(key);

            if (scores == null)
                return RespBuilder.ArrayRaw(members.Select(_ => RespBuilder.NullArray()));

            return RespBuilder.ArrayRaw(members.Select(m =>
            {
                if (!scores.TryGetValue(m, out double score)) return RespBuilder.NullArray();
                var pos = DecodeGeohash(score);
                return pos == null ? RespBuilder.NullArray() :
                    RespBuilder.ArrayRaw(new[]
                    {
                    RespBuilder.BulkString(pos.Value.Lon.ToString("R", CultureInfo.InvariantCulture)),
                    RespBuilder.BulkString(pos.Value.Lat.ToString("R", CultureInfo.InvariantCulture))
                    });
            }));
        }

        private string HandleGeoDist(string[] args)
        {
            var scores = _store.ZScoresForKey(args[4]);
            if (scores == null
                || !scores.TryGetValue(args[6], out double s1)
                || !scores.TryGetValue(args[8], out double s2))
                return RespBuilder.NullBulkString();

            var p1 = DecodeGeohash(s1);
            var p2 = DecodeGeohash(s2);
            if (p1 == null || p2 == null) return RespBuilder.NullBulkString();

            double dist = Haversine(p1.Value.Lat, p1.Value.Lon, p2.Value.Lat, p2.Value.Lon);
            return RespBuilder.BulkString(dist.ToString("R", CultureInfo.InvariantCulture));
        }

        private string HandleGeoSearch(string[] args)
        {
            string key = args[4];
            var scores = _store.ZScoresForKey(key);
            if (scores == null) return RespBuilder.ArrayRaw(Enumerable.Empty<string>());

            if (!args[6].Equals("FROMLONLAT", StringComparison.OrdinalIgnoreCase))
                return RespBuilder.Error("Only GEOSEARCH with FROMLONLAT is supported");

            double lon = double.Parse(args[8], CultureInfo.InvariantCulture);
            double lat = double.Parse(args[10], CultureInfo.InvariantCulture);

            if (!args[12].Equals("BYRADIUS", StringComparison.OrdinalIgnoreCase))
                return RespBuilder.Error("Only GEOSEARCH with BYRADIUS is supported");

            double radius = double.Parse(args[14], CultureInfo.InvariantCulture);
            string unit = args[16].ToUpper();

            var results = scores
                .Where(kv =>
                {
                    var pos = DecodeGeohash(kv.Value);
                    if (pos == null) return false;
                    double dist = Haversine(lat, lon, pos.Value.Lat, pos.Value.Lon);
                    double distInUnit = unit switch
                    {
                        "M" => dist,
                        "KM" => dist / 1000,
                        "MI" => dist / 1609.344,
                        "FT" => dist * 3.28084,
                        _ => double.MaxValue
                    };
                    return distInUnit <= radius;
                })
                .Select(kv => kv.Key)
                .ToList();

            return RespBuilder.Array(results.ToArray());
        }

        // ── Geo helpers ───────────────────────────────────────────────────────────

        // Encodes longitude and latitude into a 52-bit interleaved geohash score.
        private static double EncodeGeohash(double lon, double lat)
        {
            double lonMin = -180, lonMax = 180;
            double latMin = -85.05112878, latMax = 85.05112878;
            ulong hash = 0;

            for (int i = 0; i < 52; i++)
            {
                if (i % 2 == 0)
                {
                    // Even bits encode longitude
                    double mid = (lonMin + lonMax) / 2;
                    if (lon >= mid) { hash |= 1UL << (51 - i); lonMin = mid; }
                    else lonMax = mid;
                }
                else
                {
                    // Odd bits encode latitude
                    double mid = (latMin + latMax) / 2;
                    if (lat >= mid) { hash |= 1UL << (51 - i); latMin = mid; }
                    else latMax = mid;
                }
            }

            return (double)hash;
        }

        // Decodes a 52-bit geohash score back to (longitude, latitude).
        private static (double Lon, double Lat)? DecodeGeohash(double score)
        {
            ulong hash = (ulong)score;
            double lonMin = -180, lonMax = 180;
            double latMin = -85.05112878, latMax = 85.05112878;

            for (int i = 0; i < 52; i++)
            {
                if (i % 2 == 0)
                {
                    double mid = (lonMin + lonMax) / 2;
                    if ((hash & (1UL << (51 - i))) != 0) lonMin = mid; else lonMax = mid;
                }
                else
                {
                    double mid = (latMin + latMax) / 2;
                    if ((hash & (1UL << (51 - i))) != 0) latMin = mid; else latMax = mid;
                }
            }

            return ((lonMin + lonMax) / 2, (latMin + latMax) / 2);
        }

        // Computes the great-circle distance in metres between two (lat, lon) points.
        private static double Haversine(double lat1, double lon1, double lat2, double lon2)
        {
            const double R = 6_371_000; // Earth radius in metres
            double dLat = (lat2 - lat1) * Math.PI / 180;
            double dLon = (lon2 - lon1) * Math.PI / 180;
            double a = Math.Sin(dLat / 2) * Math.Sin(dLat / 2)
                     + Math.Cos(lat1 * Math.PI / 180) * Math.Cos(lat2 * Math.PI / 180)
                     * Math.Sin(dLon / 2) * Math.Sin(dLon / 2);
            return R * 2 * Math.Atan2(Math.Sqrt(a), Math.Sqrt(1 - a));
        }
    }
}
