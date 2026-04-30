namespace codecrafters_redis.src
{
    using System.Net.Sockets;

    // Holds all in-memory Redis data structures and exposes the operations that act on them.
    // A single lock (_lock) serialises all mutations — this matches the single-threaded
    // command execution model of real Redis and avoids deadlocks between structures.
    public class DataStore
    {
        private readonly object _lock = new();

        // Key-value store: key → (value, expiry). DateTime.MaxValue = no expiry.
        private readonly Dictionary<string, (string Value, DateTime Expiry)> _kv = new();

        // List store: key → ordered list of strings
        private readonly Dictionary<string, List<string>> _lists = new();

        // Stream store: key → (entryId → field-value list)
        private readonly Dictionary<string, Dictionary<string, List<string>>> _streams = new();

        // Sorted-set stores (two views of the same data for O(1) score lookup and ordered iteration)
        private readonly Dictionary<string, Dictionary<string, double>> _zScores = new();
        private readonly Dictionary<string, SortedSet<(double Score, string Member)>> _zSorted = new();

        // Semaphores for BLPOP — one per list name, signalled by RPUSH/LPUSH
        private readonly Dictionary<string, SemaphoreSlim> _listSignals = new();

        // Semaphores for XREAD BLOCK — one per stream key, signalled by XADD
        private readonly Dictionary<string, SemaphoreSlim> _streamSignals = new();

        // Per-client watched keys for MULTI/WATCH (key → was-modified-since-WATCH)
        public readonly Dictionary<Socket, List<string>> WatchedKeys = new();
        public readonly Dictionary<string, bool> WatchedState = new();

        // ── Key-value ────────────────────────────────────────────────────────────

        // Returns the stored value if the key exists and has not expired, otherwise null.
        public string? Get(string key)
        {
            lock (_lock)
            {
                if (!_kv.TryGetValue(key, out var entry)) return null;
                if (entry.Expiry < DateTime.MaxValue && DateTime.Now > entry.Expiry)
                {
                    _kv.Remove(key);
                    return null;
                }
                return entry.Value;
            }
        }

        // Stores a value with an optional expiry. Pass DateTime.MaxValue for no expiry.
        public void Set(string key, string value, DateTime expiry, Socket? callerSocket = null)
        {
            lock (_lock)
            {
                // Mark the key dirty for any WATCH client that is NOT the caller
                if (WatchedState.ContainsKey(key))
                {
                    var callerWatched = callerSocket != null && WatchedKeys.TryGetValue(callerSocket, out var wk)
                        ? wk : new List<string>();

                    if (!callerWatched.Contains(key))
                        WatchedState[key] = true;
                }

                _kv[key] = (value, expiry);
            }
        }

        // Increments the integer value stored at key and returns the new value.
        // Creates the key with value 1 if it does not exist.
        public (bool Ok, int Value, string? Error) Incr(string key)
        {
            lock (_lock)
            {
                if (_kv.TryGetValue(key, out var entry))
                {
                    if (!int.TryParse(entry.Value, out int n))
                        return (false, 0, "value is not an integer or out of range");
                    n++;
                    _kv[key] = (n.ToString(), entry.Expiry);
                    return (true, n, null);
                }

                _kv[key] = ("1", DateTime.MaxValue);
                return (true, 1, null);
            }
        }

        // Returns all keys currently in the KV store (including potentially expired ones).
        public IEnumerable<string> AllKeys()
        {
            lock (_lock) return _kv.Keys.ToList();
        }

        // Returns the Redis type string for a key: "string", "stream", or "none".
        public string TypeOf(string key)
        {
            lock (_lock)
            {
                if (_kv.ContainsKey(key)) return "string";
                if (_streams.ContainsKey(key)) return "stream";
                return "none";
            }
        }

        // Directly loads a key-value pair (used during RDB/AOF replay).
        public void Load(string key, string value, DateTime expiry)
        {
            lock (_lock) { _kv[key] = (value, expiry); }
        }

        // ── Lists ────────────────────────────────────────────────────────────────

        // Appends one or more values to the tail of the list and returns the new length.
        public int RPush(string key, IEnumerable<string> values)
        {
            lock (_lock)
            {
                EnsureList(key);
                foreach (string v in values)
                {
                    _lists[key].Add(v);
                    GetOrCreateListSignal(key).Release();
                }
                return _lists[key].Count;
            }
        }

        // Prepends one or more values to the head of the list and returns the new length.
        public int LPush(string key, IEnumerable<string> values)
        {
            lock (_lock)
            {
                EnsureList(key);
                foreach (string v in values)
                {
                    _lists[key] = _lists[key].Prepend(v).ToList();
                    GetOrCreateListSignal(key).Release();
                }
                return _lists[key].Count;
            }
        }

        // Returns the number of elements in the list, or 0 if the key does not exist.
        public int LLen(string key)
        {
            lock (_lock)
            {
                return _lists.TryGetValue(key, out var list) ? list.Count : 0;
            }
        }

        // Returns the sub-range [start, stop] of the list (inclusive, supports negative indices).
        public List<string> LRange(string key, int start, int stop)
        {
            lock (_lock)
            {
                if (!_lists.TryGetValue(key, out var list) || list.Count == 0)
                    return new List<string>();

                int len = list.Count;
                if (start < 0) start = Math.Max(0, start + len);
                if (stop < 0) stop = stop + len;
                if (start > stop || start >= len) return new List<string>();
                stop = Math.Min(stop, len - 1);
                return list.Skip(start).Take(stop - start + 1).ToList();
            }
        }

        // Removes and returns up to <count> elements from the head of the list.
        // Returns null if the list is empty or does not exist.
        public List<string>? LPop(string key, int count)
        {
            lock (_lock)
            {
                if (!_lists.TryGetValue(key, out var list) || list.Count == 0) return null;
                var items = list.Take(count).ToList();
                list.RemoveRange(0, items.Count);
                return items;
            }
        }

        // Blocking pop: waits until an element is available or the timeout expires.
        // Returns (listName, value) or null on timeout.
        public (string ListName, string Value)? BLPop(string key, double timeoutSeconds)
        {
            SemaphoreSlim signal = GetOrCreateListSignal(key);

            // Check immediately before waiting
            lock (_lock)
            {
                if (_lists.TryGetValue(key, out var existing) && existing.Count > 0)
                    return BuildBLPopResult(key, existing);
            }

            int waitMs = timeoutSeconds == 0
                ? Timeout.Infinite
                : Math.Max(1, (int)(timeoutSeconds * 1000) + 1000); // +1s jitter

            bool signaled = signal.Wait(waitMs);
            if (!signaled) return null;

            lock (_lock)
            {
                if (_lists.TryGetValue(key, out var list) && list.Count > 0)
                    return BuildBLPopResult(key, list);
            }

            return null;
        }

        private (string, string) BuildBLPopResult(string key, List<string> list)
        {
            string value = list[0];
            list.RemoveAt(0);
            return (key, value);
        }

        private void EnsureList(string key)
        {
            if (!_lists.ContainsKey(key))
                _lists[key] = new List<string>();
        }

        // ── Streams ──────────────────────────────────────────────────────────────

        // Appends an entry to a stream. Returns the final entry ID or an error string.
        public (bool Ok, string Result) XAdd(string key, string rawId, IReadOnlyList<string> fieldValues)
        {
            lock (_lock)
            {
                if (rawId == "0-0")
                    return (false, "The ID specified in XADD must be greater than 0-0");

                long ms;
                int seq;

                if (rawId == "*")
                {
                    // Auto-generate ID from wall clock
                    ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                    seq = 0;
                    rawId = $"{ms}-{seq}";
                }
                else
                {
                    long.TryParse(rawId.Split('-')[0], out ms);

                    if (!int.TryParse(rawId.Split('-')[1], out seq))
                    {
                        // Sequence part is "*" — auto-increment within the same millisecond bucket
                        seq = ms == 0 ? 1 : 0;

                        if (_streams.TryGetValue(key, out var ex))
                        {
                            string msStr = ms.ToString();
                            var sameMs = ex.Keys.Where(k => k.StartsWith(msStr + "-")).ToList();
                            if (sameMs.Count > 0)
                                seq = sameMs.Select(k => int.Parse(k.Split('-')[1])).Max() + 1;
                        }

                        rawId = $"{ms}-{seq}";
                    }
                }

                // Validate that the new ID is strictly greater than the last entry
                if (_streams.TryGetValue(key, out var existing) && existing.Count > 0)
                {
                    string lastId = existing.Keys.Last();
                    long.TryParse(lastId.Split('-')[0], out long lastMs);
                    int.TryParse(lastId.Split('-')[1], out int lastSeq);

                    if (ms < lastMs || (ms == lastMs && seq <= lastSeq))
                        return (false,
                            "The ID specified in XADD is equal or smaller than the target stream top item");
                }

                if (!_streams.ContainsKey(key))
                    _streams[key] = new Dictionary<string, List<string>>();

                _streams[key][rawId] = fieldValues.ToList();

                // Wake any XREAD BLOCK waiter
                GetOrCreateStreamSignal(key).Release();

                return (true, rawId);
            }
        }

        // Returns stream entries with IDs in the range [start, end] (inclusive).
        public List<(string Id, List<string> Fields)> XRange(
            string key, string start, string end)
        {
            lock (_lock)
            {
                if (!_streams.TryGetValue(key, out var entries))
                    return new();

                // Resolve "-" to the first ID and "+" to the last ID
                ParseStreamBound(start, entries, isStart: true, out long startMs, out int startSeq);
                ParseStreamBound(end, entries, isStart: false, out long endMs, out int endSeq);

                return entries
                    .Where(e =>
                    {
                        long.TryParse(e.Key.Split('-')[0], out long ms);
                        int.TryParse(e.Key.Split('-')[1], out int sq);
                        return (ms > startMs || (ms == startMs && sq >= startSeq))
                            && (ms < endMs || (ms == endMs && sq <= endSeq));
                    })
                    .Select(e => (e.Key, e.Value))
                    .ToList();
            }
        }

        // Returns the first entry with ID strictly greater than afterId, or null if none.
        public (string Id, List<string> Fields)? XReadOne(string key, string afterId)
        {
            lock (_lock) { return TryReadAfter(key, afterId); }
        }

        // Blocking read: waits until an entry newer than afterId appears or timeout expires.
        public (string Id, List<string> Fields)? XReadBlock(string key, string afterId, double timeoutMs)
        {
            // Replace "$" with the current last ID before waiting
            lock (_lock)
            {
                if (afterId == "$")
                {
                    afterId = _streams.TryGetValue(key, out var ex) && ex.Count > 0
                        ? ex.Keys.Last()
                        : "0-0";
                }

                var immediate = TryReadAfter(key, afterId);
                if (immediate != null) return immediate;
            }

            // Register semaphore AFTER the first check to avoid missing a Release()
            SemaphoreSlim signal = new SemaphoreSlim(0);
            lock (_lock) { _streamSignals[key] = signal; }

            // Double-check: an XADD may have slipped in between check and registration
            lock (_lock)
            {
                var immediate = TryReadAfter(key, afterId);
                if (immediate != null) return immediate;
            }

            int waitMs = timeoutMs == 0 ? Timeout.Infinite : Math.Max(1, (int)timeoutMs + 500);
            bool signaled = signal.Wait(waitMs);
            if (!signaled) return null;

            lock (_lock) { return TryReadAfter(key, afterId); }
        }

        // Returns the first entry with ID strictly greater than afterId (must be called under lock).
        private (string, List<string>)? TryReadAfter(string key, string afterId)
        {
            if (!_streams.TryGetValue(key, out var entries)) return null;

            long.TryParse(afterId.Split('-')[0], out long reqMs);
            int.TryParse(afterId.Split('-')[1], out int reqSeq);

            foreach (var e in entries)
            {
                long.TryParse(e.Key.Split('-')[0], out long ms);
                int.TryParse(e.Key.Split('-')[1], out int sq);
                if (ms > reqMs || (ms == reqMs && sq > reqSeq))
                    return (e.Key, e.Value);
            }
            return null;
        }

        private static void ParseStreamBound(
            string raw, Dictionary<string, List<string>> entries, bool isStart,
            out long ms, out int seq)
        {
            if (raw == "-")
            {
                string? first = entries.Keys.FirstOrDefault();
                ms = first != null ? long.Parse(first.Split('-')[0]) : 0;
                seq = first != null ? int.Parse(first.Split('-')[1]) : 0;
            }
            else if (raw == "+")
            {
                string? last = entries.Keys.LastOrDefault();
                ms = last != null ? long.Parse(last.Split('-')[0]) : long.MaxValue;
                seq = last != null ? int.Parse(last.Split('-')[1]) : 0;
            }
            else if (raw.Contains('-'))
            {
                ms = long.Parse(raw.Split('-')[0]);
                seq = int.Parse(raw.Split('-')[1]);
            }
            else
            {
                ms = long.Parse(raw);
                seq = isStart ? 0 : int.MaxValue;
            }
        }

        // ── Sorted sets ──────────────────────────────────────────────────────────

        // Adds or updates a member in the sorted set. Returns 1 if new, 0 if updated.
        public int ZAdd(string key, double score, string member)
        {
            lock (_lock) { return UpsertZMember(key, score, member); }
        }

        // Removes a member from the sorted set. Returns 1 if removed, 0 if not found.
        public int ZRem(string key, string member)
        {
            lock (_lock)
            {
                if (!_zScores.TryGetValue(key, out var scores) || !scores.ContainsKey(member))
                    return 0;
                _zSorted[key].Remove((scores[member], member));
                scores.Remove(member);
                return 1;
            }
        }

        // Returns the score of a member, or null if not found.
        public double? ZScore(string key, string member)
        {
            lock (_lock)
            {
                return _zScores.TryGetValue(key, out var scores) && scores.TryGetValue(member, out double s)
                    ? s : null;
            }
        }

        // Returns the zero-based rank of member (ascending by score), or null if not found.
        public int? ZRank(string key, string member)
        {
            lock (_lock)
            {
                if (!_zScores.TryGetValue(key, out var scores) || !scores.ContainsKey(member))
                    return null;

                double score = scores[member];
                int rank = _zSorted[key]
                    .TakeWhile(e => e.Score < score || (e.Score == score && string.Compare(e.Member, member) < 0))
                    .Count();
                return rank;
            }
        }

        // Returns the number of members in the sorted set, or 0 if it does not exist.
        public int ZCard(string key)
        {
            lock (_lock)
            {
                return _zSorted.TryGetValue(key, out var s) ? s.Count : 0;
            }
        }

        // Returns members in the index range [start, stop] (inclusive, negative indices supported).
        public List<string> ZRange(string key, int start, int stop)
        {
            lock (_lock)
            {
                if (!_zSorted.TryGetValue(key, out var set)) return new();

                var list = set.ToList();
                int count = list.Count;
                if (start < 0) start = count + start;
                if (stop < 0) stop = count + stop;
                if (start < 0) start = 0;
                if (stop >= count) stop = count - 1;
                if (start > stop || start >= count) return new();

                return list.Skip(start).Take(stop - start + 1).Select(e => e.Member).ToList();
            }
        }

        // Returns all members with their scores (used by geo commands).
        public Dictionary<string, double>? ZScoresForKey(string key)
        {
            lock (_lock)
            {
                return _zScores.TryGetValue(key, out var d) ? d : null;
            }
        }

        private int UpsertZMember(string key, double score, string member)
        {
            if (!_zScores.ContainsKey(key))
            {
                _zScores[key] = new Dictionary<string, double>();
                _zSorted[key] = new SortedSet<(double, string)>();
            }

            bool isNew = !_zScores[key].ContainsKey(member);

            if (!isNew)
                _zSorted[key].Remove((_zScores[key][member], member));

            _zScores[key][member] = score;
            _zSorted[key].Add((score, member));

            return isNew ? 1 : 0;
        }

        // ── Semaphore helpers ────────────────────────────────────────────────────

        private SemaphoreSlim GetOrCreateListSignal(string key)
        {
            lock (_lock)
            {
                if (!_listSignals.ContainsKey(key))
                    _listSignals[key] = new SemaphoreSlim(0);
                return _listSignals[key];
            }
        }

        private SemaphoreSlim GetOrCreateStreamSignal(string key)
        {
            lock (_lock)
            {
                if (!_streamSignals.ContainsKey(key))
                    _streamSignals[key] = new SemaphoreSlim(0);
                return _streamSignals[key];
            }
        }
    }
}
