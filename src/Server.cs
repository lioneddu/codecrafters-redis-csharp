using System.Net;
using System.Net.Sockets;
using System.Text;

Console.WriteLine("Logs from your program will appear here!");
Console.WriteLine("Starting server...");
TcpListener server;
string masterHost = string.Empty;
string masterPort = string.Empty;
string masterReplid = string.Empty;
string masterReplOffset = string.Empty;
string role = "master";
if (args != null && args.Length > 0)
{
    if (args[0] == "--port" && int.TryParse(args[1], out int port))
    {
        server = new TcpListener(IPAddress.Any, port);
        Console.WriteLine($"Specified port: {port}");
    }
    else
    {
        server = new TcpListener(IPAddress.Any, 6379);
        Console.WriteLine("Using default port: 6379");
    }

    if (args.Length > 2 && args[2] == "--replicaof")
    {
        masterHost = args[3].Split(" ")[0];
        masterPort = args[3].Split(" ")[1];
        role = "slave";
    }
}
else
{
    server = new TcpListener(IPAddress.Any, 6379);
    masterReplid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    masterReplOffset = "0";
    Console.WriteLine("Using default port: 6379");
}

server.Start();

// Shared stores across all clients
Dictionary<string, (string, DateTime)> store = new();
Dictionary<string, List<string>> listStore = new();
Dictionary<string, Dictionary<string, List<string>>> streamStore = new();

// One semaphore per list name — used to signal BLPOP waiters
Dictionary<string, SemaphoreSlim> listSignals = new();

// One semaphore per stream key — used to signal XREAD BLOCK waiters
Dictionary<string, SemaphoreSlim> streamSignals = new();

object lockObj = new object();

while (true)
{
    Socket client = server.AcceptSocket();
    Task.Run(() => HandleClient(client));
}

void HandleClient(Socket client)
{
    byte[] buffer = new byte[1024];
    Queue<string[]> commandQueue = new();
    bool isMultiCommandActive = false;
    while (true)
    {
        int bytesRead = client.Receive(buffer);
        if (bytesRead == 0) break; // Client disconnected

        string request = Encoding.UTF8.GetString(buffer, 0, bytesRead);
        Console.WriteLine($"Request: {request}");

        string[] args = [..request.Split("\r\n",
            StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)];

        string command = args[2];

        // Route command to the appropriate handler
        string response = _HandleRequest(ref commandQueue, ref isMultiCommandActive, args, command);

        Console.WriteLine($"Response: {response}");
        client.Send(Encoding.UTF8.GetBytes(response));
    }


}

string _ExecCommand(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue)
{
    if (isMultiCommandActive)
    {
        isMultiCommandActive = false;

        if (commandQueue.Count == 0)
        {
            return "*0\r\n";
        }

        return _RunQueuedCommands(ref commandQueue, ref isMultiCommandActive);

    }
    else
    {
        return "-ERR EXEC without MULTI\r\n";
    }
}
string _RunQueuedCommands(ref Queue<string[]> commandQueue, ref bool isMultiCommandActive)
{
    List<string> responses = new List<string>();
    while (commandQueue.Count > 0)
    {
        string[] queuedArgs = commandQueue.Dequeue();
        string queuedCommand = queuedArgs[2];
        Console.Write(queuedCommand);
        Console.WriteLine(" with args: " + string.Join(", ", queuedArgs.Skip(3)));
        responses.Add(_HandleRequest(ref commandQueue, ref isMultiCommandActive, queuedArgs, queuedCommand));
    }
    return "*" + responses.Count + "\r\n" + string.Join("", responses);
}

string _HandleRequest(ref Queue<string[]> commandQueue, ref bool isMultiCommandActive, string[] args, string command)
{
    string response = command switch
    {
        "PING" => "+PONG\r\n",
        "ECHO" => $"${args[4].Length}\r\n{args[4]}\r\n",
        "GET" => _GetValue(args, ref isMultiCommandActive, ref commandQueue),
        "SET" => _SetValue(args, ref isMultiCommandActive, ref commandQueue),
        "RPUSH" => _PushValue(args),
        "LPUSH" => _PushHeadValue(args),
        "LRANGE" => _GetRange(args),
        "LLEN" => _GetLen(args),
        "LPOP" => _PopValue(args),
        "BLPOP" => _BlockAndPopValue(args),
        "TYPE" => store.ContainsKey(args[4]) ? "+string\r\n" : streamStore.ContainsKey(args[4]) ? "+stream\r\n" : "+none\r\n",
        "XADD" => _AddStream(args),
        "XRANGE" => _QueryStream(args),
        "XREAD" => _ReadStream(args),
        "INCR" => _IncrValue(args, ref commandQueue, ref isMultiCommandActive),
        "MULTI" => _MultiCommand(args, ref isMultiCommandActive), // No actual transaction support, just a placeholder response
        "EXEC" => _ExecCommand(args, ref isMultiCommandActive, ref commandQueue),
        "DISCARD" => _DiscardTransaction(ref commandQueue, ref isMultiCommandActive),
        "INFO" => _GetInfo(args),
        _ => "-ERR unknown command\r\n"
    };
    return response;
}

string _GetInfo(string[] args)
{
    Console.WriteLine("Generating INFO response");
    Console.WriteLine("Args length: " + args.Length);
    Console.WriteLine("Requested section: " + (args.Length > 4 ? args[4] : "all"));

    string serverInfo = 
                  "redis_version:0.1.0\r\n" +
                  "redis_mode:standalone\r\n" +
                  "os:Unix\r\n" +
                  "arch_bits:64\r\n" +
                  "multiplexing_api:epoll\r\n";
    string clientInfo = 
                  $"connected_clients:{new Random().Next(1, 10)}\r\n"; // Simulated value
    string memoryInfo = 
                  $"used_memory:{new Random().Next(10000, 50000)}\r\n" + // Simulated value
                  $"used_memory_human:{new Random().Next(10, 50)}KB\r\n"; // Simulated value
    string replicationInfo =
                  $"${$"role:{role}".Length}\r\nrole:{role}\r\n" +
                  $"${$"master_replid:{masterReplid}".Length}\r\nmaster_replid:{masterReplid}\r\n" +
                  $"${$"master_repl_offset:{masterReplOffset}".Length}\r\nmaster_repl_offset:{masterReplOffset}\r\n";
                  //$"${"connected_slaves:0".Length}\r\nconnected_slaves:0\r\n";
    string info = string.Empty;

    if (args.Length > 0)
    {
        string section = args[4];
        info = section switch
        {
            "server" => serverInfo,
            "clients" => clientInfo,
            "memory" => memoryInfo,
            "replication" => $"${replicationInfo.Length}\r\n{replicationInfo}\r\n",
            _ => info
        };
    }
    return info;
}

string _MultiCommand(string[] args, ref bool isMultiCommandActive)
{
    isMultiCommandActive = true;
    return "+OK\r\n";
}





string _IncrValue(string[] args, ref Queue<string[]> commandQueue, ref bool isMultiCommandActive)
{
    string key = args[4];
    lock (lockObj)
    {
        if (isMultiCommandActive)
        {
            commandQueue.Enqueue(args);
            return "+QUEUED\r\n";
        }

        if (store.TryGetValue(key, out var value))
        {
            if (int.TryParse(value.Item1, out int intValue))
            {
                intValue++;
                store[key] = (intValue.ToString(), value.Item2);
                return $":{intValue}\r\n";
            }
            else
            {
                return "-ERR value is not an integer or out of range\r\n";
            }
        }
        else
        {
            store[key] = ("1", DateTime.MaxValue);
            return ":1\r\n";
        }
    }
}

string _ReadStream(string[] args)
{
    List<string> streamKeys = new List<string>();
    List<string> entryIds = new List<string>();

    string parameter = args[4];
    if (parameter.Equals("STREAMS", StringComparison.OrdinalIgnoreCase))
    {
        bool isMultipleStreams = args.Length > 8;

        if (isMultipleStreams)
        {
            int count = 0;
            while (!args[6 + count].Contains("-"))
            {
                Console.WriteLine("Adding stream key: " + args[6 + count]);
                streamKeys.Add(args[6 + count]);
                count += 2;
            }

            while (6 + count < args.Length)
            {
                entryIds.Add(args[6 + count]);
                count += 2;
            }

        }
        else
        {
            streamKeys.Add(args[6]);
            entryIds.Add(args[8]);
        }
    }
    else if (parameter.Equals("BLOCK", StringComparison.OrdinalIgnoreCase))
    {
        double timeoutMs = double.Parse(args[6],
            System.Globalization.CultureInfo.InvariantCulture);

        string streamKey = args[10];
        string entryId = args[12];

        // Special case: "$" means "only entries added after this XREAD command"
        // Use the last entry ID in the stream as the baseline, or "0-0" if empty
        if (entryId == "$")
        {
            lock (lockObj)
            {
                entryId = streamStore.TryGetValue(streamKey, out var existing) && existing.Count > 0
                    ? existing.Keys.Last()
                    : "0-0";
            }
        }

        // Check immediately if entries already exist — before touching the semaphore
        lock (lockObj)
        {
            string immediate = _TryReadFromStream(streamKey, entryId);
            if (immediate != null) return immediate;
        }

        // Create a FRESH semaphore with 0 tokens, registered AFTER the check above.
        // This way we only catch Release() calls from XADD commands that arrive
        // strictly after this point — old tokens are discarded.
        SemaphoreSlim freshSignal = new SemaphoreSlim(0);
        lock (lockObj)
        {
            streamSignals[streamKey] = freshSignal;
        }

        // Double-check: a XADD might have arrived between the first check and
        // the semaphore registration above
        lock (lockObj)
        {
            string immediate = _TryReadFromStream(streamKey, entryId);
            if (immediate != null) return immediate;
        }

        int waitMs = timeoutMs == 0
            ? Timeout.Infinite
            : Math.Max(1, (int)timeoutMs + 500);

        bool signaled = freshSignal.Wait(waitMs);

        if (!signaled)
            return "*-1\r\n";

        lock (lockObj)
        {
            string result = _TryReadFromStream(streamKey, entryId);
            if (result != null) return result;
        }

        return "*-1\r\n";
    }

    Console.WriteLine($"Reading from stream(s): {string.Join(", ", streamKeys)} with entry ID(s): {string.Join(", ", entryIds)}");

    List<long> millisecondsList = new List<long>();
    List<int> sequenceIdList = new List<int>();

    millisecondsList = entryIds.Select(entryId => long.Parse(entryId.Split('-')[0])).ToList();
    sequenceIdList = entryIds.Select(entryId => int.Parse(entryId.Split('-')[1])).ToList();

    List<string> queryResult = new List<string>();
    foreach (var streamKey in streamKeys)
    {
        string nextKey = String.Empty;
        if (!streamStore.TryGetValue(streamKey, out var entries))
        {
            Console.WriteLine($"Stream entries count: {entries?.Count}");
            return "*0\r\n";
        }
        int index = streamKeys.IndexOf(streamKey);

        long entryMilliseconds = millisecondsList[index];
        int entrySequenceId = sequenceIdList[index];

        foreach (var entry in entries)
        {
            string currentEntryId = entry.Key;
            long currentMilliseconds = long.Parse(currentEntryId.Split('-')[0]);
            int currentSequenceId = int.Parse(currentEntryId.Split('-')[1]);
            if ((currentMilliseconds > entryMilliseconds) || (currentMilliseconds == entryMilliseconds && currentSequenceId > entrySequenceId))
            {
                nextKey = entry.Key;
                break;
            }
        }
        string currentQueryResult = $"*2\r\n${streamKey.Length}\r\n{streamKey}\r\n*1\r\n" + $"*2\r\n${nextKey.Length}\r\n{nextKey}\r\n*{entries[nextKey].Count}\r\n" + string.Join("", entries[nextKey].Select(v => $"${v.Length}\r\n{v}\r\n"));
        queryResult.Add(currentQueryResult);
    }

    return $"*{queryResult.Count}\r\n" + string.Join("", queryResult);

}

// Tries to read the first entry from streamKey with ID > entryId.
// Returns the formatted RESP response, or null if nothing is available.
string? _TryReadFromStream(string streamKey, string entryId)
{
    if (!streamStore.TryGetValue(streamKey, out var entries))
        return null;

    long reqMs = long.Parse(entryId.Split('-')[0]);
    int reqSeq = int.Parse(entryId.Split('-')[1]);

    foreach (var entry in entries)
    {
        long curMs = long.Parse(entry.Key.Split('-')[0]);
        int curSeq = int.Parse(entry.Key.Split('-')[1]);

        if (curMs > reqMs || (curMs == reqMs && curSeq > reqSeq))
        {
            // Format: *2 [ streamKey, *1 [ *2 [ entryId, *N fields ] ] ]
            return $"*1\r\n*2\r\n${streamKey.Length}\r\n{streamKey}\r\n"
                 + $"*1\r\n*2\r\n${entry.Key.Length}\r\n{entry.Key}\r\n"
                 + $"*{entry.Value.Count}\r\n"
                 + string.Join("", entry.Value.Select(v => $"${v.Length}\r\n{v}\r\n"));
        }
    }

    return null;
}

string _QueryStream(string[] args)
{
    string streamKey = args[4];
    string start = args[6];
    string end = args[8];

    long startMilliseconds = 0;
    int startSequenceId = 0;
    long endMilliseconds = long.MaxValue;
    int endSequenceId = 0;

    if (!streamStore.TryGetValue(streamKey, out var entries))
    {
        Console.WriteLine($"Stream entries count: {entries?.Count}");
        return "*0\r\n";
    }

    if (start.Equals("-"))
    {
        if (entries.Keys.FirstOrDefault() is string key)
        {
            startMilliseconds = long.Parse(key.Split('-')[0]);
            startSequenceId = int.Parse(key.Split('-')[1]);
        }

    }
    else if (start.Contains("-"))
    {
        startMilliseconds = long.Parse(start.Split('-')[0]);
        startSequenceId = int.Parse(start.Split('-')[1]);
    }
    else
    {
        startMilliseconds = long.Parse(start);
    }



    if (end.Equals("+"))
    {
        if (entries.Keys.LastOrDefault() is string key)
        {
            endMilliseconds = long.Parse(key.Split('-')[0]);
            endSequenceId = int.Parse(key.Split('-')[1]);
        }

    }
    else if (end.Contains("-"))
    {
        endMilliseconds = long.Parse(end.Split('-')[0]);
        endSequenceId = int.Parse(end.Split('-')[1]);
    }
    else
    {
        endMilliseconds = long.Parse(end);
    }
    Console.WriteLine($"Querying stream: {streamKey} from {startMilliseconds}-{startSequenceId} to {endMilliseconds}-{endSequenceId}");
    Console.WriteLine($"Stream store contains key: {streamStore.ContainsKey(streamKey)}");
    Console.WriteLine($"Stream count: {streamStore.Count}");


    Console.WriteLine($"Searching indexes");

    //searching start key
    int startIndex = entries.Keys.ToList().FindIndex(key =>
    {
        long currentMilliseconds = long.Parse(key.Split('-')[0]);
        int currentSequenceId = int.Parse(key.Split('-')[1]);
        return currentMilliseconds > startMilliseconds || (currentMilliseconds == startMilliseconds && currentSequenceId >= startSequenceId);
    });
    Console.WriteLine($"Start index: {startIndex}");
    int endIndex = entries.Keys.ToList().FindIndex(key =>
    {
        long currentMilliseconds = long.Parse(key.Split('-')[0]);
        int currentSequenceId = int.Parse(key.Split('-')[1]);
        return currentMilliseconds > endMilliseconds || (currentMilliseconds == endMilliseconds && currentSequenceId >= endSequenceId);
    });
    Console.WriteLine($"End index: {endIndex}");
    var queryResult = entries.ToList().GetRange(startIndex, endIndex - startIndex + 1).ToList();
    int queryCount = queryResult.Count;
    Console.WriteLine($"Query result count: {queryCount}");
    string finalResponse = $"*{queryCount}\r\n";
    queryResult.ForEach(entry =>
    {
        string entryId = entry.Key;
        List<string> fieldValues = entry.Value;
        string fieldValuesStr = string.Join("", fieldValues.Select(v => $"${v.Length}\r\n{v}\r\n"));
        string responseEntry = $"*2\r\n${entryId.Length}\r\n{entryId}\r\n*{fieldValues.Count}\r\n{fieldValuesStr}";
        finalResponse += responseEntry;
    });

    return finalResponse;
}

string _AddStream(string[] args)
{
    string streamKey = args[4];
    string entryId = args[6];
    Console.WriteLine("Adding to stream: " + streamKey + " with entry ID: " + entryId);
    if (entryId == "0-0")
    {
        return "-ERR The ID specified in XADD must be greater than 0-0\r\n";
    }

    long currentMilliseconds = 0;
    int currentSequenceId = 0;
    if (entryId == "*")
    {
        //Auto generate entry id
        currentMilliseconds = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        currentSequenceId = 0;
        entryId = $"{currentMilliseconds}-{currentSequenceId}";

    }
    else
    {
        long.TryParse(entryId.Split('-')[0], out currentMilliseconds);
        if (!int.TryParse(entryId.Split('-')[1], out currentSequenceId))
        {
            Console.WriteLine("It is an asterisk");
            Console.WriteLine("Current milliseconds: " + currentMilliseconds);
            Console.WriteLine("Current sequence id: " + currentSequenceId);
            if (currentMilliseconds == 0)
            {
                currentSequenceId = 1;
            }
            else if (streamStore[streamKey].Keys.Any(key => key.StartsWith(currentMilliseconds.ToString())))
            {
                List<string> sequenceIds = streamStore[streamKey].Keys.Where(key => key.StartsWith(currentMilliseconds.ToString()))
                    .Select(key => key.Split('-')[1])
                    .ToList();
                if (sequenceIds.Count > 0)
                {
                    currentSequenceId = sequenceIds.Select(int.Parse).Max() + 1;
                }
            }
            else
            {
                currentSequenceId = 0;
            }

            entryId = $"{currentMilliseconds}-{currentSequenceId}";
            Console.WriteLine("Generated entry ID: " + entryId);

        }
    }


    string? lastEntryId = streamStore.TryGetValue(streamKey, out Dictionary<string, List<string>>? value) && value.Count > 0
        ? value.Keys.Last()
        : null;

    if (lastEntryId != null)
    {
        long.TryParse(lastEntryId.Split('-')[0], out long milliseconds);

        int.TryParse(lastEntryId.Split('-')[1], out int sequenceId);

        Console.WriteLine($"Last entry ID: {lastEntryId}, current entry ID: {entryId}");
        Console.WriteLine($"Last entry milliseconds: {milliseconds}, current entry milliseconds: {currentMilliseconds}");

        if (currentMilliseconds < milliseconds || (currentMilliseconds == milliseconds && currentSequenceId <= sequenceId))
        {
            return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        }
    }

    int pairs = 1;
    while (6 + pairs * 2 < args.Length)
    {
        Console.WriteLine("Len args: " + args.Length);
        if (!streamStore.ContainsKey(streamKey))
        {
            Console.WriteLine("Creating dict ");
            streamStore[streamKey] = new();
        }

        if (!streamStore[streamKey].ContainsKey(entryId))
        {
            Console.WriteLine("Creating list for entry ID: " + entryId);
            streamStore[streamKey][entryId] = new List<string>();
        }
        ;
        Console.WriteLine($"Adding field-value pair to stream: {args[6 + pairs * 2]}");
        streamStore[streamKey][entryId].Add(args[6 + pairs * 2]);
        // Wake up one XREAD BLOCK waiter for this specific stream
        _GetOrCreateStreamSignal(streamKey).Release();
        pairs++;
    }

    return $"${entryId.Length}\r\n{entryId}\r\n";
}

// Returns or creates a SemaphoreSlim for the given list name
SemaphoreSlim _GetOrCreateSignal(string listName)
{
    lock (lockObj)
    {
        if (!listSignals.ContainsKey(listName))
            listSignals[listName] = new SemaphoreSlim(0);
        return listSignals[listName];
    }
}

// Returns or creates a SemaphoreSlim for the given stream key
SemaphoreSlim _GetOrCreateStreamSignal(string streamKey)
{
    lock (lockObj)
    {
        if (!streamSignals.ContainsKey(streamKey))
            streamSignals[streamKey] = new SemaphoreSlim(0);
        return streamSignals[streamKey];
    }
}

// BLPOP: blocks until an element is available or timeout expires
string _BlockAndPopValue(string[] args)
{
    string listName = args[4];

    double timeoutSeconds = args.Length > 6
        ? double.Parse(args[6], System.Globalization.CultureInfo.InvariantCulture)
        : 0;

    SemaphoreSlim signal = _GetOrCreateSignal(listName);

    // Check immediately if the list already has elements
    lock (lockObj)
    {
        if (listStore.ContainsKey(listName) && listStore[listName].Count > 0)
            return _BuildBLPopResponse(listName);
    }

    // Add 100ms of tolerance to account for network/scheduling jitter
    // The RESP spec does not require sub-millisecond precision on timeouts
    const int jitterMs = 1000;
    int waitMs = timeoutSeconds == 0
        ? Timeout.Infinite
        : Math.Max(1, (int)(timeoutSeconds * 1000) + jitterMs);

    bool signaled = signal.Wait(waitMs);

    if (!signaled)
        return "*-1\r\n"; // Timeout expired, return null array

    // Re-check after wake-up (another client might have already popped the element)
    lock (lockObj)
    {
        if (listStore.ContainsKey(listName) && listStore[listName].Count > 0)
            return _BuildBLPopResponse(listName);
    }

    return "*-1\r\n";
}

// Pops the first element and formats the BLPOP two-element array response
string _BuildBLPopResponse(string listName)
{
    string value = listStore[listName][0];
    listStore[listName].RemoveAt(0);
    return $"*2\r\n${listName.Length}\r\n{listName}\r\n${value.Length}\r\n{value}\r\n";
}

// RPUSH: appends elements to the tail, signals any BLPOP waiters
string _PushValue(string[] args)
{
    string listName = args[4];
    lock (lockObj)
    {
        if (!listStore.ContainsKey(listName))
            listStore[listName] = new List<string>();

        for (int i = 0; i < args.Length - 5; i += 2)
        {
            listStore[listName].Add(args[6 + i]);

            // Wake up one BLPOP waiter for this specific list
            _GetOrCreateSignal(listName).Release();
        }

        return $":{listStore[listName].Count}\r\n";
    }
}

// LPUSH: prepends elements to the head, signals any BLPOP waiters
string _PushHeadValue(string[] args)
{
    string listName = args[4];
    lock (lockObj)
    {
        if (!listStore.ContainsKey(listName))
            listStore[listName] = new List<string>();

        for (int i = 0; i < args.Length - 5; i += 2)
        {
            listStore[listName] = listStore[listName].Prepend(args[6 + i]).ToList();
            _GetOrCreateSignal(listName).Release();
        }

        return $":{listStore[listName].Count}\r\n";
    }
}

// LLEN: returns the length of the list, or 0 if it doesn't exist
string _GetLen(string[] args)
{
    lock (lockObj)
    {
        return listStore.ContainsKey(args[4])
            ? $":{listStore[args[4]].Count}\r\n"
            : ":0\r\n";
    }
}

// LRANGE: returns a sub-range of the list, supports negative indices
string _GetRange(string[] args)
{
    string listName = args[4];
    lock (lockObj)
    {
        int startIndex = args.Length > 5 ? int.Parse(args[6]) : 0;
        int stopIndex = args.Length > 7 ? int.Parse(args[8]) : -1;
        bool isValidList = listStore.ContainsKey(listName);
        int listLength = isValidList ? listStore[listName].Count : 0;

        // Resolve negative indices from the end of the list
        if (startIndex < 0) startIndex = Math.Max(0, startIndex + listLength);
        if (stopIndex < 0) stopIndex = stopIndex + listLength;

        if (!isValidList || startIndex > stopIndex || startIndex >= listLength)
            return "*0\r\n";

        stopIndex = Math.Min(stopIndex, listLength - 1);

        string[] listValues = listStore[listName]
            .Skip(startIndex)
            .Take(stopIndex - startIndex + 1)
            .ToArray();

        return $"*{listValues.Length}\r\n"
               + string.Join("", listValues.Select(v => $"${v.Length}\r\n{v}\r\n"));
    }
}

// GET: retrieves a value, removing it if it has expired
string _GetValue(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue)
{
    lock (lockObj)
    {

        if (isMultiCommandActive)
        {
            commandQueue.Enqueue(args);
            return "+QUEUED\r\n";
        }

        if (store.TryGetValue(args[4], out (string, DateTime) value))
        {
            if (DateTime.Now > value.Item2 && value.Item2 < DateTime.MaxValue)
                store.Remove(args[4]);
            else
                return $"${value.Item1.Length}\r\n{value.Item1}\r\n";
        }
        return "$-1\r\n";
    }
}

// SET: stores a value with optional EX (seconds) or PX (milliseconds) expiry
string _SetValue(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue)
{
    lock (lockObj)
    {
        try
        {
            if (isMultiCommandActive)
            {
                commandQueue.Enqueue(args);
                return "+QUEUED\r\n";
            }

            if (args.Length > 8 && args[8].ToUpper() is "EX" or "PX")
            {
                int delay = int.Parse(args[10]);
                delay = args[8].ToUpper() is "EX" ? delay * 1000 : delay;
                store[args[4]] = (args[6], DateTime.Now.AddMilliseconds(delay));
            }
            else
            {
                store[args[4]] = (args[6], DateTime.MaxValue);
            }
        }
        catch { Console.WriteLine("Error setting value"); }

        return "+OK\r\n";
    }
}

// LPOP: removes and returns one or more elements from the head of the list
string _PopValue(string[] args)
{
    lock (lockObj)
    {
        bool isValidList = listStore.ContainsKey(args[4]) && listStore[args[4]].Count > 0;
        int elementCount = args.Length > 5 ? int.Parse(args[6]) : 1;

        if (isValidList)
        {
            string[] items = listStore[args[4]].Take(elementCount).ToArray();
            listStore[args[4]].RemoveRange(0, items.Length);

            return items.Length > 1
                ? $"*{items.Length}\r\n" + string.Join("", items.Select(v => $"${v.Length}\r\n{v}\r\n"))
                : $"${items[0].Length}\r\n{items[0]}\r\n";
        }

        return "$-1\r\n";
    }
}

string _DiscardTransaction(ref Queue<string[]> commandQueue, ref bool isMultiCommandActive)
{

    if (isMultiCommandActive)
    {
        isMultiCommandActive = false;
        commandQueue.Clear();
        return "+OK\r\n";
    }
    else
    {
        return "-ERR DISCARD without MULTI\r\n";
    }
}