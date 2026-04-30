using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

Console.WriteLine("Logs from your program will appear here!");
Console.WriteLine("Starting server...");
TcpListener server;

// Valori di default
string masterHost = string.Empty;
string masterPort = string.Empty;
string masterReplid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
string rdbDirPath = "/app";
string rdbFilename = string.Empty;
string appendonly = "no";
string appenddirname = "appendonlydir";
string appendfilename = "appendonly.aof";
string appendfsync = "everysec";
int masterReplOffset = 0;
string role = "master";
string password = string.Empty;
int listeningPort = 6379;

if (args != null && args.Length > 0)
{
    for (int i = 0; i < args.Length; i++)
    {
        string currentArg = args[i].ToLower();

        bool hasNext = i + 1 < args.Length;

        switch (currentArg)
        {
            case "--dir":
                if (hasNext) rdbDirPath = args[++i];
                break;

            case "--dbfilename":
                if (hasNext) rdbFilename = args[++i];
                break;

            case "--appendonly":
                if (hasNext) appendonly = args[++i];
                break;

            case "--appenddirname":
                if (hasNext) appenddirname = args[++i];
                break;

            case "--appendfilename":
                if (hasNext) appendfilename = args[++i];
                break;

            case "--appendfsync":
                if (hasNext) appendfsync = args[++i];
                break;

            case "--port":
                if (hasNext && int.TryParse(args[++i], out int p))
                {
                    listeningPort = p;
                }
                break;

            case "--replicaof":
                if (hasNext)
                {
                    string nextVal = args[++i];
                    var parts = nextVal.Split(' ');

                    if (parts.Length == 2)
                    {
                        // Caso: --replicaof "127.0.0.1 6379"
                        masterHost = parts[0];
                        masterPort = parts[1];
                    }
                    else if (i + 1 < args.Length)
                    {
                        // Caso: --replicaof 127.0.0.1 6379 (due argomenti distinti)
                        masterHost = nextVal;
                        masterPort = args[++i];
                    }
                    role = "slave";
                }
                break;
        }
    }
}


static List<List<string>> ParseResp(string input)
{
	var result = new List<List<string>>();
	int i = 0;

	while (i < input.Length) {
		var list = new List<string>();

		// *N
		if (input[i] != '*')
			throw new Exception("Not valid format");

		i++;
		int count = ReadNumber(input, ref i);
		list.Add("*" + count);

		ExpectCRLF(input, ref i);

		for (int j = 0; j < count; j++) {
			// $L
			if (input[i] != '$')
				throw new Exception("Not valid format");

			i++;
			int len = ReadNumber(input, ref i);
			list.Add("$" + len);

			ExpectCRLF(input, ref i);

			// valore
			string value = input.Substring(i, len);
			list.Add(value);

			i += len;
			ExpectCRLF(input, ref i);
		}

		result.Add(list);
	}

	return result;
}

static int ReadNumber(string s, ref int i)
{
	int start = i;
	while (s[i] != '\r') i++;
	return int.Parse(s.Substring(start, i - start));
}

static void ExpectCRLF(string s, ref int i)
{
	if (s[i] != '\r' || s[i + 1] != '\n')
		throw new Exception("CRLF atteso");

	i += 2;
}

server = new TcpListener(IPAddress.Any, listeningPort);
Console.WriteLine($"[INFO] Role: {role}");
Console.WriteLine($"[INFO] Port: {listeningPort}");
if (role == "slave")
    Console.WriteLine($"[INFO] Master: {masterHost}:{masterPort}");


server.Start();

// Shared stores across all clients
Dictionary<string, (string, DateTime)> store = new();
Dictionary<string, List<string>> listStore = new();
Dictionary<string, Dictionary<string, List<string>>> streamStore = new();

// One semaphore per list name — used to signal BLPOP waiters
Dictionary<string, SemaphoreSlim> listSignals = new();

// One semaphore per stream key — used to signal XREAD BLOCK waiters
Dictionary<string, SemaphoreSlim> streamSignals = new();

// Replica state: maps each connected replica socket to its last acknowledged offset
Dictionary<Socket, int> replicaOffsets = new();

Dictionary<string, List<Socket>> channelSubscribers = new();

// member -> score (for ZSCORE lookups)
Dictionary<string, Dictionary<string, double>> zSetScores = new();

// sorted list of (score, member) pairs per key
Dictionary<string, SortedSet<(double score, string member)>> zSetSorted = new(); // sorted set mantains ordering by score, then member lexicographically

// Dict of watched keys per client socket
Dictionary<Socket, List<string>> watchedKeys = new();

// current state of watched keys (whether they were modified since the WATCH command)
Dictionary<string, bool> watchedKeysState = new();

object lockObj = new object();

if (role == "slave")
{
    Task.Run(() => _ConnectToMaster(masterHost, masterPort));
}

if (!string.IsNullOrEmpty(rdbDirPath) && !string.IsNullOrEmpty(rdbFilename))
{

    LoadRdbFile(rdbDirPath + "/" + rdbFilename);

}

if (appendonly == "yes") {
	string aofFilePath = $"{rdbDirPath}/{appenddirname}/{appendfilename}.1.incr.aof";
	Console.WriteLine($"[INFO] Append-only mode enabled. AOF file: {aofFilePath}, fsync policy: {appendfsync}");
	if (Directory.Exists($"{rdbDirPath}/{appenddirname}")) {
		// If the append directory already exists, we assume there's an existing AOF file to find inside the manifest file
		string manifestContent = File.ReadAllText(rdbDirPath + "/" + appenddirname + "/" + appendfilename + ".manifest");
		//string newManifestContent = manifestContent.Replace("seq 1", "seq 2");
		//string newManifestContent = manifestContent.Replace("file " + appendfilename + ".1.incr.aof", "file " + appendfilename + ".2.incr.aof");
		string firstLine = manifestContent.Split("\n")[0];
		Console.WriteLine($"First line of manifest: {firstLine}");
		//we assume in the first line there is type i file e.g. "file appendonly.aof seq 1 type i"
		string trimmedAofFilePath = firstLine.Substring(firstLine.IndexOf("file ") + 5).Trim().Split(' ')[0];
		Console.WriteLine($"Trimmed AOF file path from manifest: {trimmedAofFilePath}");
		string aofFileText = File.ReadAllText(rdbDirPath + "/" + appenddirname + "/" + trimmedAofFilePath);
		List<List<string>> parsedAof = ParseResp(aofFileText);
		Console.WriteLine($"Parsed AOF file with {parsedAof.Count} commands");

		foreach (var cmd in parsedAof) {
			Console.WriteLine($"Command: {string.Join(", ", cmd)}");
			Queue<string[]> list = new Queue<string[]>();
			bool dummyMulti = false;
			bool dummySubscribeMode = false;
			bool dummyIsAuthenticated = true; // Assume authenticated for AOF replay

			_HandleRequest(ref list, ref dummySubscribeMode, ref dummyMulti, cmd.ToArray(), cmd[2].ToUpper(), null, ref dummyIsAuthenticated);
		}


	}
	else {
		//Create if not existing
		Directory.CreateDirectory($"{rdbDirPath}/{appenddirname}");
		File.Create(aofFilePath).Close();
		File.WriteAllLines($"{rdbDirPath}/{appenddirname}/{appendfilename}.manifest", new[] {
	$"file {appendfilename}.1.incr.aof seq 1 type i"
});
	}

}

async Task _ConnectToMaster(string masterHost, string masterPort)
{
    Console.WriteLine($"Connecting to master at {masterHost}:{masterPort}...");

    using TcpClient tcpClient = new TcpClient();
    await tcpClient.ConnectAsync(masterHost, int.Parse(masterPort));

    NetworkStream stream = tcpClient.GetStream();

    // ── Handshake: send each step and read the response as plain text ────────

    // Sends a RESP message and reads the immediate text response (safe for +OK / +PONG)
    async Task Send(string message)
    {
        await stream.WriteAsync(Encoding.UTF8.GetBytes(message));
    }

    async Task<string> ReadLine()
    {
        // Read until we have at least one complete \r\n-terminated line
        var buf = new List<byte>();
        byte[] one = new byte[1];
        while (true)
        {
            await stream.ReadAsync(one);
            buf.Add(one[0]);
            if (buf.Count >= 2 && buf[^2] == '\r' && buf[^1] == '\n')
                return Encoding.UTF8.GetString(buf.ToArray());
        }
    }

    // Step 1: PING
    await Send(BuildRespArray("PING"));
    Console.WriteLine($"Master replied to PING: {(await ReadLine()).Trim()}");

    // Step 2a: REPLCONF listening-port
    string listeningPort = server.LocalEndpoint.ToString()!.Split(':')[1];
    await Send(BuildRespArray("REPLCONF", "listening-port", listeningPort));
    Console.WriteLine($"Master replied to REPLCONF 1: {(await ReadLine()).Trim()}");

    // Step 2b: REPLCONF capa
    await Send(BuildRespArray("REPLCONF", "capa", "psync2"));
    Console.WriteLine($"Master replied to REPLCONF 2: {(await ReadLine()).Trim()}");

    // Step 3: PSYNC — master replies with "+FULLRESYNC <id> <offset>\r\n"
    await Send(BuildRespArray("PSYNC", "?", "-1"));
    string fullresync = (await ReadLine()).Trim();
    Console.WriteLine($"Master replied to PSYNC: {fullresync}");

    // ── Skip the RDB file ────────────────────────────────────────────────────
    // After FULLRESYNC the master sends: $<length>\r\n<binary RDB bytes>
    // We read the header line to learn the exact byte count, then consume
    // exactly that many bytes — leaving the stream positioned at the first
    // propagated command.

    string rdbHeader = (await ReadLine()).Trim(); // e.g. "$88"
    int rdbLength = int.Parse(rdbHeader.TrimStart('$'));
    Console.WriteLine($"RDB file length: {rdbLength} bytes — skipping");

    // Read exactly rdbLength bytes (may require multiple reads)
    byte[] rdbSink = new byte[rdbLength];
    int rdbRead = 0;
    while (rdbRead < rdbLength)
    {
        int n = await stream.ReadAsync(rdbSink, rdbRead, rdbLength - rdbRead);
        if (n == 0) return; // Master disconnected mid-RDB
        rdbRead += n;
    }

    Console.WriteLine("Handshake complete. Listening for propagated commands...");

    // Tracks how many bytes of replication stream have been processed.
    // REPLCONF GETACK does not count — only commands that modify state do.
    int replOffset = 0;

    // ── Command receive loop ─────────────────────────────────────────────────
    // Commands arrive as RESP arrays. Multiple commands may be batched in one
    // TCP segment, so we buffer raw bytes and extract complete arrays one by one.

    var pending = new List<byte>();
    byte[] chunk = new byte[4096];

    while (true)
    {
        int n = await stream.ReadAsync(chunk);
        if (n == 0) break; // Master disconnected

        pending.AddRange(chunk.Take(n));

        // Extract every complete RESP array from the pending buffer
        while (true)
        {
            // Convert pending bytes to string only for RESP text parsing.
            // After skipping the RDB, all remaining data is valid UTF-8 RESP.
            string buf = Encoding.UTF8.GetString(pending.ToArray());

            if (!buf.StartsWith('*')) break;

            string[] lines = buf.Split("\r\n");
            if (lines.Length < 2) break;

            if (!int.TryParse(lines[0].TrimStart('*'), out int argCount)) break;

            // A RESP array of N elements = 1 header line + N×2 lines ($len + value)
            int totalLines = 1 + argCount * 2;
            if (lines.Length < totalLines + 1) break; // +1 for trailing empty after last \r\n

            string[] cmdArgs = lines.Take(totalLines).ToArray();
            string command = cmdArgs[2].ToUpper();
            Console.WriteLine($"Replica received propagated command: {command}");

            // Calculate byte size of this command before processing it
            int consumedBytes = Encoding.UTF8.GetByteCount(
                string.Join("\r\n", lines.Take(totalLines))) + 2; // +2 for trailing \r\n

            // REPLCONF GETACK is the only command the replica must respond to
            bool isGetAck = command == "REPLCONF" &&
                            cmdArgs.Length > 4 &&
                            cmdArgs[4].Equals("GETACK", StringComparison.OrdinalIgnoreCase);

            if (isGetAck)
            {
                // Reply with the number of bytes processed so far (excluding this GETACK)
                string ack = BuildRespArray("REPLCONF", "ACK", replOffset.ToString());
                await stream.WriteAsync(Encoding.UTF8.GetBytes(ack));
                Console.WriteLine($"Sent REPLCONF ACK {replOffset} to master");

                // GETACK itself counts towards the offset for the NEXT ack
                replOffset += consumedBytes;
            }
            else
            {
                // Process the command using the shared handler — discard the response.
                Queue<string[]> dummyQueue = new();

                bool dummyMulti = false;
                bool dummySubscribeMode = false;
                bool dummyIsAuthenticated = false;
                _HandleRequest(ref dummyQueue, ref dummySubscribeMode, ref dummyMulti, cmdArgs, command, tcpClient.Client, ref dummyIsAuthenticated);

                // Every command received advances the offset
                replOffset += consumedBytes;
                Console.WriteLine($"Replica received propagated command: {command} — offset now {replOffset}");
            }

            // Remove the consumed bytes from the pending buffer
            pending.RemoveRange(0, consumedBytes);
        }
    }
}

while (true)
{
    Socket client = server.AcceptSocket();
    Task.Run(() => HandleClient(client));
}

// ─── RESP serialization helpers ────────────────────────────────────────────

// Encodes a single bulk string: $<len>\r\n<value>\r\n
// Use for any single string value returned to the client
string BuildBulkString(string value) =>
    $"${value.Length}\r\n{value}\r\n";

// Encodes a null bulk string: $-1\r\n (key not found / nil result)
string BuildNullBulkString() => "$-1\r\n";

// Encodes a null array reply: *-1\r\n (element not found)
string BuildNullArray() => "*-1\r\n";

// Encodes an integer reply: :<value>\r\n
string BuildInteger(int value) => $":{value}\r\n";

// Encodes a simple string (status reply): +<value>\r\n
string BuildSimpleString(string value) => $"+{value}\r\n";

// Encodes an error reply: -ERR <message>\r\n
string BuildError(string message) => $"-ERR {message}\r\n";

// Encodes an error reply: -WRONGPASS <message>\r\n
string BuildWrongPassError(string message) => $"-WRONGPASS {message}\r\n";

// Encodes an error reply: -NOAUTH <message>\r\n
string BuildNoAuthError(string message) => $"-NOAUTH {message}\r\n";


// Encodes a RESP array from an arbitrary number of string parts.
// Each part is encoded as a bulk string inside the array.
// Used both for building server responses and for client-side commands (handshake).
string BuildRespArray(params string[] parts)
{
    var sb = new StringBuilder();
    sb.Append($"*{parts.Length}\r\n");
    foreach (string part in parts)
        sb.Append(BuildBulkString(part));
    return sb.ToString();
}

// Encodes a RESP array of already-serialized RESP elements (used when
// the array items are themselves arrays or bulk strings built elsewhere)
string BuildRespArrayRaw(IEnumerable<string> rawItems)
{
    var items = rawItems.ToList();
    return $"*{items.Count}\r\n" + string.Join("", items);
}

// Propagates a write command to all registered replica sockets.
// Commands are sent as RESP arrays — the same format the master received them in.
// Replicas process them silently without sending a response back.
void _PropagateToReplicas(string[] originalArgs)
{
    // Rebuild the original command as a RESP array from the parsed tokens.
    // originalArgs layout from the RESP parse: [*, count, cmd, $, len, arg1, $, len, arg2 ...]
    // We extract the command name and its arguments (every other token starting at index 2).
    var parts = new List<string>();
    for (int i = 2; i < originalArgs.Length; i += 2)
        parts.Add(originalArgs[i]);

    string payload = BuildRespArray(parts.ToArray());
    byte[] bytes = Encoding.UTF8.GetBytes(payload);

    lock (lockObj)
    {
        foreach (Socket replica in replicaOffsets.Keys)
        {
            try
            {
                replica.Send(bytes);
                Console.WriteLine($"Propagated to replica: {payload.Trim()}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Failed to propagate to replica: {ex.Message}");
            }
        }

        // Advance master offset by the byte length of what was sent
        masterReplOffset += bytes.Length;
        Console.WriteLine($"Master repl offset now: {masterReplOffset}");
    }
}

// Sends REPLCONF GETACK * to all replicas and waits until either:
// - at least <requiredAcks> replicas have confirmed offset >= <targetOffset>, or
// - <timeoutMs> milliseconds have elapsed.
// Returns the count of replicas that are in sync.
int _WaitForReplicas(int requiredAcks, int timeoutMs, int targetOffset)
{
    // If no writes have been propagated, all replicas are trivially in sync
    if (targetOffset == 0)
    {
        lock (lockObj) return replicaOffsets.Count;
    }

    // Send REPLCONF GETACK * to every replica to request their current offset
    byte[] getAck = Encoding.UTF8.GetBytes(BuildRespArray("REPLCONF", "GETACK", "*"));
    lock (lockObj)
    {
        foreach (Socket replica in replicaOffsets.Keys)
        {
            try { replica.Send(getAck); }
            catch { /* replica may have disconnected */ }
        }
    }

    // Poll until enough ACKs arrive or timeout expires
    var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs == 0 ? int.MaxValue : timeoutMs);
    while (DateTime.UtcNow < deadline)
    {
        lock (lockObj)
        {
            int synced = replicaOffsets.Values.Count(offset => offset >= targetOffset);
            if (synced >= requiredAcks) return synced;
        }
        Thread.Sleep(50); // Poll every 50ms
    }

    lock (lockObj)
        return replicaOffsets.Values.Count(offset => offset >= targetOffset);
}

// WAIT <numreplicas> <timeout>
// Blocks until <numreplicas> replicas have acknowledged all writes, or timeout expires.
// Returns the number of replicas that are currently in sync.
string _HandleWait(string[] args)
{
    int requiredAcks = int.Parse(args[4]);
    int timeoutMs = int.Parse(args[6]);

    int targetOffset;
    lock (lockObj) targetOffset = masterReplOffset;

    int synced = _WaitForReplicas(requiredAcks, timeoutMs, targetOffset);
    return BuildInteger(synced);
}

// ─── Client handler ─────────────────────────────────────────────────────────

void HandleClient(Socket client)
{
    byte[] buffer = new byte[1024];
    Queue<string[]> commandQueue = new();

    bool isMultiCommandActive = false;
    bool isSubscribeModeActive = false;
    bool isAuthenticated = string.IsNullOrEmpty(password); // If no password is set, clients are considered authenticated by default

    while (true)
    {
        int bytesRead = client.Receive(buffer);
        if (bytesRead == 0) break; // Client disconnected


		string request = Encoding.UTF8.GetString(buffer, 0, bytesRead);
        Console.WriteLine($"Request: {request}");

		string[] args = [..request.Split("\r\n",
            StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)];

        string command = args[2];
        bool isWriteCommand = !new[] { "PING", "ECHO", "GET", "TYPE", "INFO", "KEYS", "SUBSCRIBE", "UNSUBSCRIBE", "PUBLISH", "ZRANK", "ZRANGE", "ZCARD", "ZSCORE", "GEOPOS", "GEODIST", "GEOSEARCH", "ACL", "AUTH" }.Contains(command);

		//Write the raw request to AOF if enabled
		if (isWriteCommand && appendfsync.Equals("always", StringComparison.OrdinalIgnoreCase) || (appendfsync.Equals("everysec", StringComparison.OrdinalIgnoreCase) && new Random().NextDouble() < 0.1)) {
            Console.WriteLine("Appending to aof file");
            try {
                if (File.Exists(rdbDirPath + "/" + appenddirname + "/" + appendfilename + ".manifest")) {
                    string manifestContent = File.ReadAllText(rdbDirPath + "/" + appenddirname + "/" + appendfilename + ".manifest");
                    //string newManifestContent = manifestContent.Replace("seq 1", "seq 2");
                    //string newManifestContent = manifestContent.Replace("file " + appendfilename + ".1.incr.aof", "file " + appendfilename + ".2.incr.aof");
                    string firstLine = manifestContent.Split("\n")[0];
                    Console.WriteLine($"First line of manifest: {firstLine}");
                    string trimmedAofFilePath = firstLine.Substring(firstLine.IndexOf("file ") + 5).Trim().Split(' ')[0];
                    Console.WriteLine($"Trimmed AOF file path from manifest: {trimmedAofFilePath}");
                    File.AppendAllText(rdbDirPath + "/" + appenddirname + "/" + trimmedAofFilePath, request, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
                }
            }
            catch (Exception ex) {
                Console.WriteLine($"Error writing to AOF file: {ex.Message}");
                Console.WriteLine(ex.ToString());
            }
        }

		if (!isAuthenticated && command.ToUpper() != "AUTH")
        {
            string error = BuildNoAuthError("Authentication required.");
            Console.WriteLine($"Response: {error}");
            client.Send(Encoding.UTF8.GetBytes(error));
            continue;
        }

        // REPLCONF ACK arrives from a replica in response to GETACK.
        // Update its offset and do NOT send any response back.
        if (command == "REPLCONF" &&
            args.Length > 4 &&
            args[4].Equals("ACK", StringComparison.OrdinalIgnoreCase))
        {
            if (int.TryParse(args[6], out int ackOffset))
            {
                lock (lockObj)
                {
                    if (replicaOffsets.ContainsKey(client))
                    {
                        replicaOffsets[client] = ackOffset;
                        Console.WriteLine($"Replica ACK received: offset={ackOffset}");
                    }
                }
            }
            continue; // No response to replica
        }

        // Route command to the appropriate handler
        string response = _HandleRequest(ref commandQueue, ref isSubscribeModeActive, ref isMultiCommandActive, args, command, client, ref isAuthenticated);

        Console.WriteLine($"Response: {response}");
        client.Send(Encoding.UTF8.GetBytes(response));

        // PSYNC requires a binary RDB payload sent immediately after the text response.
        // We cannot route this through string-based helpers because the RDB bytes
        // are not valid UTF-8 — sending them as a string would corrupt the data.
        if (command == "PSYNC")
        {
            byte[] rdb = _BuildEmptyRdbFile();
            // RDB framing: $<length>\r\n<binary> — note: NO trailing \r\n (unlike bulk strings)
            byte[] header = Encoding.UTF8.GetBytes($"${rdb.Length}\r\n");
            client.Send(header);
            client.Send(rdb);

            // Register this socket as a replica so write commands get propagated to it
            lock (lockObj)
            {
                replicaOffsets[client] = 0;
                Console.WriteLine($"Replica registered. Total replicas: {replicaOffsets.Count}");
            }
        }
    }
}

// ─── Transaction helpers ────────────────────────────────────────────────────

string _ExecCommand(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue, ref bool isSubscribeModeActive, Socket client, ref bool isAuthenticated)
{
    if (isMultiCommandActive)
    {
        isMultiCommandActive = false;

        // Return empty array when the transaction queue was empty
        if (commandQueue.Count == 0)
            return "*0\r\n";

        if (watchedKeys.ContainsKey(client))
        {
            foreach (string key in watchedKeys[client])
            {
                if (watchedKeysState.ContainsKey(key) && watchedKeysState[key])
                {
                    // If any watched key was modified, discard the transaction and return null
                    commandQueue.Clear();
                    watchedKeys.Clear();
                    watchedKeysState.Clear();
                    return BuildNullArray();
                }
            }
        }

        watchedKeys.Clear();
        watchedKeysState.Clear();

        return _RunQueuedCommands(ref commandQueue, ref isSubscribeModeActive, ref isMultiCommandActive, client, ref isAuthenticated);
    }
    else
    {
        return BuildError("EXEC without MULTI");
    }
}

string _RunQueuedCommands(ref Queue<string[]> commandQueue, ref bool isSubscribeModeActive, ref bool isMultiCommandActive, Socket client, ref bool isAuthenticated)
{
    // Execute every queued command and collect their individual responses
    List<string> responses = new List<string>();
    while (commandQueue.Count > 0)
    {
        string[] queuedArgs = commandQueue.Dequeue();
        string queuedCommand = queuedArgs[2];
        Console.Write(queuedCommand);
        Console.WriteLine(" with args: " + string.Join(", ", queuedArgs.Skip(3)));
        responses.Add(_HandleRequest(ref commandQueue, ref isSubscribeModeActive, ref isMultiCommandActive, queuedArgs, queuedCommand, client, ref isAuthenticated));
    }
    return BuildRespArrayRaw(responses);
}

// ─── Command dispatcher ──────────────────────────────────────────────────────

string _HandleRequest(ref Queue<string[]> commandQueue, ref bool isSubscribeModeActive, ref bool isMultiCommandActive, string[] args, string command, Socket client, ref bool isAuthenticated)
{
    string allowedSubscribeCommands = "SUBSCRIBE|PSUBSCRIBE|UNSUBSCRIBE|PUNSUBSCRIBE|PING|QUIT";

    if (isSubscribeModeActive && !allowedSubscribeCommands.Contains(command))
    {
        return BuildError($"Can't execute '{command}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");
    }

    string response = command switch
    {
        "PING" => isSubscribeModeActive ? BuildRespArray("pong", "") : BuildSimpleString("PONG"),
        "ECHO" => BuildBulkString(args[4]),
        "GET" => _GetValue(args, ref isMultiCommandActive, ref commandQueue),
        "SET" => _SetValue(args, ref isMultiCommandActive, ref commandQueue, client),
        "RPUSH" => _PushValue(args),
        "LPUSH" => _PushHeadValue(args),
        "LRANGE" => _GetRange(args),
        "LLEN" => _GetLen(args),
        "LPOP" => _PopValue(args),
        "BLPOP" => _BlockAndPopValue(args),
        "TYPE" => store.ContainsKey(args[4])
                    ? BuildSimpleString("string")
                    : streamStore.ContainsKey(args[4])
                        ? BuildSimpleString("stream")
                        : BuildSimpleString("none"),
        "XADD" => _AddStream(args),
        "XRANGE" => _QueryStream(args),
        "XREAD" => _ReadStream(args),
        "INCR" => _IncrValue(args, ref commandQueue, ref isMultiCommandActive),
        "MULTI" => _MultiCommand(args, ref isMultiCommandActive),
        "EXEC" => _ExecCommand(args, ref isMultiCommandActive, ref commandQueue, ref isSubscribeModeActive, client, ref isAuthenticated),
        "DISCARD" => _DiscardTransaction(ref commandQueue, ref isMultiCommandActive),
        "INFO" => _GetInfo(args),
        "REPLCONF" => BuildSimpleString("OK"),         // REPLCONF is sent by replicas during handshake — always acknowledge
        "PSYNC" => BuildSimpleString($"FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0"), // PSYNC is sent by replicas during handshake — reply with a dummy FULLRESYNC
        "WAIT" => _HandleWait(args),                      // WAIT is sent by replicas after processing each command — reply with 0 replicas acknowledged for simplicity    
        "CONFIG" => _HandleConfigRequest(args),
        "KEYS" => _FindKeys(args),
        "SUBSCRIBE" => _Subscribe(args, ref isSubscribeModeActive, client),
        "UNSUBSCRIBE" => _Unsubscribe(args, ref isSubscribeModeActive, client),
        "PUBLISH" => _Publish(args),
        "ZADD" => _AddSortedSet(args),
        "ZRANK" => _GetSortedSetRank(args),
        "ZRANGE" => _GetSortedSetRange(args),
        "ZCARD" => _GetSortedSetCard(args),
        "ZSCORE" => _GetSortedSetScore(args),
        "ZREM" => _RemoveSortedSetMember(args),
        "GEOADD" => _AddGeo(args),
        "GEOPOS" => _GetGeoPos(args),
        "GEODIST" => _GeoDist(args),
        "GEOSEARCH" => _GeoSearch(args),
        "ACL" => _HandleAcl(args),
        "AUTH" => _HandleAuth(args, ref isAuthenticated),
        "WATCH" => _HandleWatch(args, ref isMultiCommandActive, client),
        "UNWATCH" => _HandleUnwatch(),
        _ => BuildError("unknown command")
    };
    return response;
}

string _HandleUnwatch()
{
    watchedKeys.Clear();
    watchedKeysState.Clear();

    return BuildSimpleString("OK");
}

string _HandleWatch(string[] args, ref bool isMultiCommandActive, Socket client)
{
    if (isMultiCommandActive)
    {
        return BuildError("WATCH inside MULTI is not allowed");
    }

    for (int i = 4; i < args.Length; i += 2)
    {
        if (!watchedKeys.ContainsKey(client))
        {
            watchedKeys[client] = new List<string>();
        }
        watchedKeys[client].Add(args[i]);
        watchedKeysState[args[i]] = false;
    }

    return BuildSimpleString("OK");
}

string _HandleAuth(string[] args, ref bool isAuthenticated)
{
    string username = args[4];
    string currentPassword = args[6];

    var inputBytes = Encoding.UTF8.GetBytes(currentPassword);
    var inputHash = SHA256.HashData(inputBytes);
    currentPassword = Convert.ToHexString(inputHash).ToLowerInvariant();

    if (currentPassword != password)
    {
        return BuildWrongPassError(" invalid username-password pair or user is disabled.");
        isAuthenticated = false;
    }
    else
    {
        isAuthenticated = true;
        return BuildSimpleString("OK");
    }

}

string _HandleAcl(string[] args)
{
    string command = args[4].ToUpper();
    if (command == "WHOAMI")
    {
        return BuildBulkString("default");
    }

    if (command == "GETUSER")
    {
        IEnumerable<string> BuildGetUserResponse()
        {
            yield return BuildBulkString("flags");
            yield return string.IsNullOrEmpty(password) ? BuildRespArray("nopass") : BuildRespArray();
            yield return BuildBulkString("passwords");
            yield return string.IsNullOrEmpty(password) ? BuildRespArray() : BuildRespArray(password);
        }
        return BuildRespArrayRaw(BuildGetUserResponse());
        //return BuildRespArrayRaw(new[] {
        //    BuildBulkString("default"), // username
        //    BuildBulkString("on"),      // enabled
        //    BuildBulkString("allkeys"), // key patterns
        //    BuildBulkString("allcommands"), // command categories
        //    BuildBulkString(""),       // passwords (empty since Redis 7.0)
        //});
    }

    if (command == "SETUSER")
    {
        string username = args[6];
        if (args.Length > 6 && args[8].Equals("ON", StringComparison.OrdinalIgnoreCase))
        {
            password = string.Empty;
            return BuildSimpleString("OK");
        }
        else if (args.Length > 6 && args[8].Equals("OFF", StringComparison.OrdinalIgnoreCase))
        {
            password = "disabled";
            return BuildSimpleString("OK");
        }
        else if (args.Length > 6 && args[8].StartsWith(">", StringComparison.OrdinalIgnoreCase))
        {

            var inputBytes = Encoding.UTF8.GetBytes(args[8].Replace(">", ""));
            var inputHash = SHA256.HashData(inputBytes);
            password = Convert.ToHexString(inputHash).ToLowerInvariant();
            return BuildSimpleString("OK");
        }
    }
    return BuildError("ACL command not fully implemented in this mock server");
}

string _GeoSearch(string[] args)
{
    string key = args[4];
    if (!zSetScores.ContainsKey(key))
    {
        return BuildRespArrayRaw(Enumerable.Empty<string>());
    }

    if (args.Length < 10 || !args[6].Equals("FROMLONLAT", StringComparison.OrdinalIgnoreCase))
    {
        return BuildError("Only GEOSEARCH with FROMLONLAT is supported in this implementation");
    }

    double longitude = double.Parse(args[8], CultureInfo.InvariantCulture);
    double latitude = double.Parse(args[10], CultureInfo.InvariantCulture);

    if (longitude < -180 || longitude > 180 || latitude < -85.05112878 || latitude > 85.05112878)
    {
        return BuildError($"invalid longitude,latitude pair {longitude},{latitude}");
    }

    if (args.Length < 14 || !args[12].Equals("BYRADIUS", StringComparison.OrdinalIgnoreCase))
    {
        return BuildError("Only GEOSEARCH with BYRADIUS is supported in this implementation");
    }

    double radius = double.Parse(args[14], CultureInfo.InvariantCulture);
    string unit = args[16].ToUpper();

    List<string> results = new List<string>();
    foreach (var member in zSetScores[key].Keys)
    {
        var pos = _DecodeGeohash(zSetScores[key][member]);
        if (pos == null) continue;
        double distance = Haversine.calculate(latitude, longitude, pos.Value.latitude, pos.Value.longitude);
        double distanceInUnit = unit switch
        {
            "M" => distance,
            "KM" => distance / 1000,
            "MI" => distance / 1609.344,
            "FT" => distance * 3.28084,
            _ => double.MaxValue
        };
        if (distanceInUnit <= radius)
        {
            results.Add(member);
        }
    }

    return BuildRespArray(results.ToArray());
}

string _GeoDist(string[] args)
{
    string key = args[4];
    string member1 = args[6];
    string member2 = args[8];

    if (!zSetScores.ContainsKey(key) ||
       !zSetScores[key].ContainsKey(member1) ||
       !zSetScores[key].ContainsKey(member2))
    {
        return BuildNullBulkString();
    }

    var pos1 = _DecodeGeohash(zSetScores[key][member1]);
    var pos2 = _DecodeGeohash(zSetScores[key][member2]);

    if (pos1 == null || pos2 == null)
    {
        return BuildNullBulkString();
    }

    double distance = Haversine.calculate(pos1.Value.latitude, pos1.Value.longitude, pos2.Value.latitude, pos2.Value.longitude);
    return BuildBulkString(distance.ToString("R", CultureInfo.InvariantCulture));
}

string _GetGeoPos(string[] args)
{
    string key = args[4];
    var members = args.Skip(6).Where((_, i) => i % 2 == 0).ToArray();

    // If the key doesn't exist, return a null array for each requested member
    if (!zSetScores.ContainsKey(key))
    {
        return BuildRespArrayRaw(members.Select(_ => BuildNullArray()));
    }

    var positions = members.Select(member =>
    {
        if (zSetScores[key].ContainsKey(member))
        {
            return _DecodeGeohash(zSetScores[key][member]);
        }
        return null;
    }).ToArray();

    return BuildRespArrayRaw(positions.Select(pos => pos != null
        ? BuildRespArrayRaw(new[] {
            BuildBulkString(pos.Value.longitude.ToString("R", CultureInfo.InvariantCulture)),
            BuildBulkString(pos.Value.latitude.ToString("R", CultureInfo.InvariantCulture))
        })
        : BuildNullArray()));
}

(double longitude, double latitude)? _DecodeGeohash(double geohash)
{
    ulong hash = (ulong)geohash;
    int precision = 52;
    double lonMin = -180, lonMax = 180;
    double latMin = -85.05112878, latMax = 85.05112878;

    for (int i = 0; i < precision; i++)
    {
        if (i % 2 == 0)
        {
            // Even bits → longitude
            double mid = (lonMin + lonMax) / 2;
            if ((hash & (1UL << (precision - 1 - i))) != 0)
            {
                lonMin = mid;
            }
            else
            {
                lonMax = mid;
            }
        }
        else
        {
            // Odd bits → latitude
            double mid = (latMin + latMax) / 2;
            if ((hash & (1UL << (precision - 1 - i))) != 0)
            {
                latMin = mid;
            }
            else
            {
                latMax = mid;
            }
        }
    }

    return ((lonMin + lonMax) / 2, (latMin + latMax) / 2);
}

string _AddSortedSet(string[] args)
{
    lock (lockObj)
    {
        string key = args[4];
        double score = double.Parse(args[6], CultureInfo.InvariantCulture);
        string member = args[8];
        return BuildInteger(_UpsertSortedSetMember(key, score, member));
    }
}

string _AddGeo(string[] args)
{
    string key = args[4];
    double longitude = double.Parse(args[6], CultureInfo.InvariantCulture);
    double latitude = double.Parse(args[8], CultureInfo.InvariantCulture);
    string member = args[10];

    if (longitude < -180 || longitude > 180 || latitude < -85.05112878 || latitude > 85.05112878)
    {
        return BuildError($"invalid longitude,latitude pair {longitude},{latitude}");
    }

    double geohash = _EncodeGeohash(longitude, latitude);

    lock (lockObj)
    {
        return BuildInteger(_UpsertSortedSetMember(key, geohash, member));
    }
}

// Encodes longitude and latitude into a 52-bit geohash score compatible with Redis
double _EncodeGeohash(double longitude, double latitude)
{
    double lonMin = -180, lonMax = 180;
    double latMin = -85.05112878, latMax = 85.05112878;
    ulong geohash = 0;

    for (int i = 0; i < 52; i++)
    {
        if (i % 2 == 0)
        {
            // Even bits → longitude
            double mid = (lonMin + lonMax) / 2;
            if (longitude >= mid) { geohash |= 1UL << (51 - i); lonMin = mid; }
            else lonMax = mid;
        }
        else
        {
            // Odd bits → latitude
            double mid = (latMin + latMax) / 2;
            if (latitude >= mid) { geohash |= 1UL << (51 - i); latMin = mid; }
            else latMax = mid;
        }
    }

    Console.WriteLine($"Encoding: lon={longitude}, lat={latitude}");
    Console.WriteLine($"Got:      {geohash}");
    Console.WriteLine($"Got bin:  {Convert.ToString((long)geohash, 2).PadLeft(52, '0')}");
    Console.WriteLine($"Exp bin:  {Convert.ToString(755535534939195L, 2).PadLeft(52, '0')}");

    return (double)geohash;
}

// Upserts a member with the given score into the sorted set for the given key.
// Returns 1 if the member is new, 0 if it was updated.
int _UpsertSortedSetMember(string key, double score, string member)
{
    if (!zSetScores.ContainsKey(key))
    {
        zSetScores[key] = new Dictionary<string, double>();
        zSetSorted[key] = new SortedSet<(double score, string member)>();
    }
    bool isNewMember = !zSetScores[key].ContainsKey(member);

    if (!isNewMember)
    {
        double oldScore = zSetScores[key][member];
        zSetSorted[key].Remove((oldScore, member));
    }

    zSetScores[key][member] = score;
    zSetSorted[key].Add((score, member));

    return isNewMember ? 1 : 0;
}

string _RemoveSortedSetMember(string[] args)
{
    string key = args[4];
    string member = args[6];

    lock (lockObj)
    {
        if (!zSetScores.ContainsKey(key) || !zSetScores[key].ContainsKey(member))
        {
            return BuildInteger(0);
        }

        zSetSorted[key].Remove((zSetScores[key][member], member));
        zSetScores[key].Remove(member);
        return BuildInteger(1);
    }

}

string _GetSortedSetScore(string[] args)
{
    string key = args[4];
    string member = args[6];

    lock (lockObj)
    {
        if (!zSetScores.ContainsKey(key) || !zSetScores[key].ContainsKey(member))
        {
            return BuildNullBulkString();
        }
        double score = zSetScores[key][member];
        return BuildBulkString(score.ToString(CultureInfo.InvariantCulture));
    }
}

string _GetSortedSetCard(string[] args)
{
    string key = args[4];
    lock (lockObj)
    {
        if (!zSetSorted.ContainsKey(key))
        {
            return BuildInteger(0);
        }
        return BuildInteger(zSetSorted[key].Count);
    }
}

string _GetSortedSetRange(string[] args)
{
    string key = args[4];
    int start = int.Parse(args[6]);
    int end = int.Parse(args[8]);

    lock (lockObj)
    {
        if (!zSetSorted.ContainsKey(key))
        {
            return BuildRespArrayRaw(Enumerable.Empty<string>());
        }
        var sortedSet = zSetSorted[key].ToList();
        int count = sortedSet.Count;
        // Handle negative indices
        if (start < 0) start = count + start;
        if (end < 0) end = count + end;
        if (start < 0) start = 0;
        if (end >= count) end = count - 1;
        if (start > end || start >= count)
        {
            return BuildRespArrayRaw(Enumerable.Empty<string>());
        }
        var rangeItems = sortedSet.Skip(start).Take(end - start + 1);
        return BuildRespArrayRaw(rangeItems.Select(item => BuildBulkString(item.member)));
    }
}

string _GetSortedSetRank(string[] args)
{
    string key = args[4];
    string member = args[6];

    lock (lockObj)
    {
        if (!zSetScores.ContainsKey(key) || !zSetScores[key].ContainsKey(member))
        {
            return BuildNullBulkString();
        }
        double score = zSetScores[key][member];
        var sortedSet = zSetSorted[key];
        int rank = sortedSet.TakeWhile(item => item.score < score ||
                                             (item.score == score && string.Compare(item.member, member) < 0))
                            .Count();
        return BuildInteger(rank);
    }
}

string _Unsubscribe(string[] args, ref bool isSubscribeModeActive, Socket client)
{
    string channel = args[4];
    //isSubscribeModeActive = false;
    int subscribedChannels = 0;
    if (client != null)
    {

        lock (lockObj)
        {
            if (channelSubscribers.ContainsKey(channel))
                channelSubscribers[channel].Remove(client);

            foreach (var channelSubscribers in channelSubscribers.Values)
            {
                if (channelSubscribers.Contains(client))
                    subscribedChannels++;
            }
        }
    }

    IEnumerable<string> BuildSubscribeResponse(int channelsCount)
    {
        yield return BuildBulkString("unsubscribe");
        yield return BuildBulkString(channel);
        yield return BuildInteger(channelsCount);
    }

    return BuildRespArrayRaw(BuildSubscribeResponse(subscribedChannels));
}

string _Publish(string[] args)
{
    string channel = args[4];
    string message = args[6];

    if (!channelSubscribers.ContainsKey(channel))
        return BuildInteger(0);

    foreach (Socket client in channelSubscribers[channel])
    {
        // Send the message to each subscriber
        client.Send(Encoding.UTF8.GetBytes(BuildRespArray("message", channel, message)));
    }

    return BuildInteger(channelSubscribers[channel].Count);
}

string _Subscribe(string[] args, ref bool isSubscribeModeActive, Socket client) // Socket is a reference type - non need of ref keyword
{
    string channel = args[4];
    isSubscribeModeActive = true;
    int subscribedChannels = 0;
    if (client != null)
    {

        lock (lockObj)
        {
            if (!channelSubscribers.ContainsKey(channel))
                channelSubscribers[channel] = new List<Socket>();

            channelSubscribers[channel].Add(client);

            foreach (var channelSubscribers in channelSubscribers.Values)
            {
                if (channelSubscribers.Contains(client))
                    subscribedChannels++;
            }
        }
    }

    IEnumerable<string> BuildSubscribeResponse(int channelsCount)
    {
        yield return BuildBulkString("subscribe");
        yield return BuildBulkString(channel);
        yield return BuildInteger(channelsCount);
    }

    return BuildRespArrayRaw(BuildSubscribeResponse(subscribedChannels));
}

void LoadRdbFile(string filePath)
{
    if (!File.Exists(filePath)) return;

    Console.WriteLine($"Loading RDB file from {filePath}...");
    // RDB file parsing
    using FileStream fs = File.OpenRead(filePath);
    using BinaryReader reader = new(fs, Encoding.UTF8, leaveOpen: false);
    // Skip the RDB header (9 bytes) and version (4 bytes)
    byte[] header = reader.ReadBytes(9);
    if (header.Length != 9 ||
        Encoding.ASCII.GetString(header) != "REDIS0011")
    {
        throw new InvalidDataException("Invalid or unsupported RDB header.");
    }

    List<ParsedEntry> entries = new();


    while (reader.BaseStream.Position < reader.BaseStream.Length)
    {
        byte opCode = reader.ReadByte();

        if (opCode == 0xFA)
        {
            _ = ReadString(reader);
            _ = ReadString(reader);
            continue;
        }

        if (opCode == 0xFE)
        {
            _ = ReadLength(reader);
            continue;
        }

        if (opCode == 0xFB)
        {
            _ = ReadLength(reader);
            _ = ReadLength(reader);
            continue;
        }

        if (opCode == 0xFF)
        {
            _ = reader.ReadBytes(8);
            break;
        }

        DateTimeOffset? expiresAtUtc = null;
        byte valueType;

        if (opCode == 0xFC)
        {
            ulong expireMs = reader.ReadUInt64();
            expiresAtUtc =
                DateTimeOffset.FromUnixTimeMilliseconds((long)expireMs);
            valueType = reader.ReadByte();
        }
        else if (opCode == 0xFD)
        {
            uint expireSeconds = reader.ReadUInt32();
            expiresAtUtc = DateTimeOffset.FromUnixTimeSeconds(expireSeconds);
            valueType = reader.ReadByte();
        }
        else
        {
            valueType = opCode;
        }

        if (valueType != 0x00)
        {
            throw new NotSupportedException(
                $"Unsupported RDB value type '{valueType}'.");
        }

        string key = ReadString(reader);
        string value = ReadString(reader);

        entries.Add(new ParsedEntry(key, value, expiresAtUtc));
    }

    foreach (var entry in entries)
    {
        Console.WriteLine(entry);
        store[entry.Key] = (entry.Value, entry.ExpiresAtUtc?.DateTime ?? DateTime.MaxValue);
    }
}

string _FindKeys(string[] args)
{
    string pattern = args[4];

    if (string.IsNullOrEmpty(pattern) || !File.Exists(rdbDirPath + "/" + rdbFilename))
    {
        return "*0\r\n";
    }



    // For simplicity, we only support the "*" pattern which matches all keys.
    if (pattern == "*")
    {


        return BuildRespArray(store.Keys.ToArray());
    }

    return BuildRespArray(); // Return empty array for unsupported patterns 

}

static string ReadString(BinaryReader reader)
{
    EncodedLength encodedLength = ReadEncodedLength(reader);

    if (!encodedLength.IsSpecialEncoding)
    {
        byte[] bytes = reader.ReadBytes((int)encodedLength.Value);
        if (bytes.Length != (int)encodedLength.Value)
        {
            throw new EndOfStreamException(
                "Unexpected end of stream while reading RDB string.");
        }

        return Encoding.UTF8.GetString(bytes);
    }

    return encodedLength.Value switch
    {
        0 => reader.ReadSByte().ToString(CultureInfo.InvariantCulture),
        1 => reader.ReadInt16().ToString(CultureInfo.InvariantCulture),
        2 => reader.ReadInt32().ToString(CultureInfo.InvariantCulture),
        3 => throw new NotSupportedException(
            "LZF-compressed strings are not supported."),
        _ => throw new InvalidDataException(
            "Invalid string encoding type in RDB data.")
    };
}

static ulong ReadLength(BinaryReader reader)
{
    EncodedLength encodedLength = ReadEncodedLength(reader);
    if (encodedLength.IsSpecialEncoding)
    {
        throw new InvalidDataException(
            "Expected plain length encoding but found special encoding.");
    }

    return encodedLength.Value;
}

static EncodedLength ReadEncodedLength(BinaryReader reader)
{
    byte firstByte = reader.ReadByte();
    byte topTwoBits = (byte)(firstByte >> 6);

    return topTwoBits switch
    {
        0b00 => new EncodedLength(false, (ulong)(firstByte & 0b0011_1111)),
        0b01 =>
            new EncodedLength(false, (ulong)(((firstByte & 0b0011_1111) << 8) |
                                             reader.ReadByte())),
        0b10 => new EncodedLength(false, ReadUInt32BigEndian(reader)),
        0b11 => new EncodedLength(true, (ulong)(firstByte & 0b0011_1111)),
        _ => throw new InvalidDataException("Invalid RDB length encoding.")
    };
}

static uint ReadUInt32BigEndian(BinaryReader reader)
{
    byte[] bytes = reader.ReadBytes(4);
    if (bytes.Length != 4)
    {
        throw new EndOfStreamException(
            "Unexpected end of stream while reading 32-bit value.");
    }

    return ((uint)bytes[0] << 24) | ((uint)bytes[1] << 16) |
           ((uint)bytes[2] << 8) | bytes[3];
}

string _HandleConfigRequest(string[] args)
{
    string subcommand = args[4].ToUpper();
    if (subcommand == "GET")
    {
        switch (args[6].ToLower())
        {
            case "dir":
                return BuildRespArray("dir", rdbDirPath);
            case "dbfilename":
                return BuildRespArray("dbfilename", rdbFilename);
            case "appendonly":
                return BuildRespArray("appendonly", appendonly);
            case "appenddirname":
                return BuildRespArray("appenddirname", appenddirname);
            case "appendfilename":
                return BuildRespArray("appendfilename", appendfilename);
            case "appendfsync":
                return BuildRespArray("appendfsync", appendfsync);
            default:
                return BuildRespArray(args[6], ""); // Return empty string for unknown keys
        }
    }
    else
    {
        return BuildError("unsupported CONFIG subcommand");
    }
}

// Decodes the hardcoded empty RDB file from hex into raw bytes.
// Must stay as byte[] — converting to string would corrupt non-UTF-8 bytes (e.g. 0xBF).
byte[] _BuildEmptyRdbFile()
{
    const string hex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2";
    byte[] bytes = new byte[hex.Length / 2];
    for (int i = 0; i < hex.Length; i += 2)
        bytes[i / 2] = Convert.ToByte(hex.Substring(i, 2), 16);
    return bytes;
}

// ─── INFO ────────────────────────────────────────────────────────────────────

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
        $"used_memory:{new Random().Next(10000, 50000)}\r\n" +    // Simulated value
        $"used_memory_human:{new Random().Next(10, 50)}KB\r\n";   // Simulated value

    // Build each replication field as its own bulk string, then concatenate
    string replicationInfo =
        BuildBulkString($"role:{role}") +
        BuildBulkString($"master_replid:{masterReplid}") +
        BuildBulkString($"master_repl_offset:{masterReplOffset}");

    string info = string.Empty;

    if (args.Length > 0)
    {
        string section = args[4];
        info = section switch
        {
            "server" => serverInfo,
            "clients" => clientInfo,
            "memory" => memoryInfo,
            "replication" => BuildBulkString(replicationInfo),
            _ => info
        };
    }
    return info;
}

// ─── MULTI / EXEC / DISCARD ──────────────────────────────────────────────────

// MULTI: opens a transaction block; subsequent commands are queued
string _MultiCommand(string[] args, ref bool isMultiCommandActive)
{
    isMultiCommandActive = true;
    return BuildSimpleString("OK");
}

// DISCARD: aborts the current transaction and clears the queue
string _DiscardTransaction(ref Queue<string[]> commandQueue, ref bool isMultiCommandActive)
{
    if (isMultiCommandActive)
    {
        isMultiCommandActive = false;
        commandQueue.Clear();
        watchedKeys.Clear();
        watchedKeysState.Clear();
        return BuildSimpleString("OK");
    }
    else
    {
        return BuildError("DISCARD without MULTI");
    }
}

// ─── INCR ────────────────────────────────────────────────────────────────────

string _IncrValue(string[] args, ref Queue<string[]> commandQueue, ref bool isMultiCommandActive)
{
    string key = args[4];
    lock (lockObj)
    {
        // Queue the command if inside a MULTI block
        if (isMultiCommandActive)
        {
            commandQueue.Enqueue(args);
            return BuildSimpleString("QUEUED");
        }

        if (store.TryGetValue(key, out var value))
        {
            if (int.TryParse(value.Item1, out int intValue))
            {
                intValue++;
                store[key] = (intValue.ToString(), value.Item2);
                return BuildInteger(intValue);
            }
            else
            {
                return BuildError("value is not an integer or out of range");
            }
        }
        else
        {
            // Key did not exist — initialise it to 1
            store[key] = ("1", DateTime.MaxValue);
            return BuildInteger(1);
        }
    }
}

// ─── XREAD ──────────────────────────────────────────────────────────────────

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

        // "$" means "only entries added after this XREAD call" —
        // use the last existing entry ID as the baseline
        if (entryId == "$")
        {
            lock (lockObj)
            {
                entryId = streamStore.TryGetValue(streamKey, out var existing) && existing.Count > 0
                    ? existing.Keys.Last()
                    : "0-0";
            }
        }

        // Check immediately before touching the semaphore
        lock (lockObj)
        {
            string immediate = _TryReadFromStream(streamKey, entryId);
            if (immediate != null) return immediate;
        }

        // Register a fresh semaphore AFTER the check so we only catch
        // Release() calls from XADD commands that arrive strictly after this point
        SemaphoreSlim freshSignal = new SemaphoreSlim(0);
        lock (lockObj)
        {
            streamSignals[streamKey] = freshSignal;
        }

        // Double-check: an XADD might have slipped in between the first check
        // and the semaphore registration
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

    Console.WriteLine($"Reading from stream(s): {string.Join(", ", streamKeys)} " +
                      $"with entry ID(s): {string.Join(", ", entryIds)}");

    List<long> millisecondsList = entryIds
        .Select(id => long.Parse(id.Split('-')[0]))
        .ToList();
    List<int> sequenceIdList = entryIds
        .Select(id => int.Parse(id.Split('-')[1]))
        .ToList();

    List<string> queryResult = new List<string>();
    foreach (var streamKey in streamKeys)
    {
        if (!streamStore.TryGetValue(streamKey, out var entries))
        {
            Console.WriteLine($"Stream entries count: {entries?.Count}");
            return "*0\r\n";
        }

        int index = streamKeys.IndexOf(streamKey);
        long entryMilliseconds = millisecondsList[index];
        int entrySequenceId = sequenceIdList[index];

        string nextKey = string.Empty;
        foreach (var entry in entries)
        {
            long curMs = long.Parse(entry.Key.Split('-')[0]);
            int curSeq = int.Parse(entry.Key.Split('-')[1]);
            if (curMs > entryMilliseconds || (curMs == entryMilliseconds && curSeq > entrySequenceId))
            {
                nextKey = entry.Key;
                break;
            }
        }

        // Structure: *2 [ streamKey, *1 [ *2 [ entryId, *N fields ] ] ]
        // fields is already a *N array — do NOT wrap it again
        string fieldValues = BuildRespArrayRaw(
            entries[nextKey].Select(v => BuildBulkString(v)));

        string entryBlock =
            $"*2\r\n{BuildBulkString(nextKey)}{fieldValues}";

        string currentQueryResult =
            $"*2\r\n{BuildBulkString(streamKey)}*1\r\n{entryBlock}";

        queryResult.Add(currentQueryResult);
    }

    return BuildRespArrayRaw(queryResult);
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
            // Structure: *1 [ *2 [ streamKey, *1 [ *2 [ entryId, *N fields ] ] ] ]
            // fields is already a *N array — do NOT wrap it again
            string fields = BuildRespArrayRaw(
                entry.Value.Select(v => BuildBulkString(v)));
            string entryBlock =
                $"*2\r\n{BuildBulkString(entry.Key)}{fields}";
            return $"*1\r\n*2\r\n{BuildBulkString(streamKey)}*1\r\n{entryBlock}";
        }
    }

    return null;
}

// ─── XRANGE ──────────────────────────────────────────────────────────────────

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

    // Resolve start boundary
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

    // Resolve end boundary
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

    Console.WriteLine($"Querying stream: {streamKey} " +
                      $"from {startMilliseconds}-{startSequenceId} " +
                      $"to {endMilliseconds}-{endSequenceId}");

    // Find the first index that falls within the start boundary
    int startIndex = entries.Keys.ToList().FindIndex(key =>
    {
        long ms = long.Parse(key.Split('-')[0]);
        int seq = int.Parse(key.Split('-')[1]);
        return ms > startMilliseconds || (ms == startMilliseconds && seq >= startSequenceId);
    });

    // Find the last index that falls within the end boundary
    int endIndex = entries.Keys.ToList().FindIndex(key =>
    {
        long ms = long.Parse(key.Split('-')[0]);
        int seq = int.Parse(key.Split('-')[1]);
        return ms > endMilliseconds || (ms == endMilliseconds && seq >= endSequenceId);
    });

    Console.WriteLine($"Start index: {startIndex}, End index: {endIndex}");

    var queryResult = entries.ToList().GetRange(startIndex, endIndex - startIndex + 1);

    // Build *2 [ entryId, *N fields ] for each matching entry
    var entryBlocks = queryResult.Select(entry =>
    {
        string fields = BuildRespArrayRaw(entry.Value.Select(v => BuildBulkString(v)));
        return $"*2\r\n{BuildBulkString(entry.Key)}{fields}";
    });

    return BuildRespArrayRaw(entryBlocks);
}

// ─── XADD ────────────────────────────────────────────────────────────────────

string _AddStream(string[] args)
{
    string streamKey = args[4];
    string entryId = args[6];
    Console.WriteLine($"Adding to stream: {streamKey} with entry ID: {entryId}");

    if (entryId == "0-0")
        return BuildError("The ID specified in XADD must be greater than 0-0");

    long currentMilliseconds = 0;
    int currentSequenceId = 0;

    if (entryId == "*")
    {
        // Auto-generate entry ID from current time
        currentMilliseconds = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        currentSequenceId = 0;
        entryId = $"{currentMilliseconds}-{currentSequenceId}";
    }
    else
    {
        long.TryParse(entryId.Split('-')[0], out currentMilliseconds);

        if (!int.TryParse(entryId.Split('-')[1], out currentSequenceId))
        {
            // Sequence part is "*" — auto-increment within the same millisecond bucket
            Console.WriteLine($"Auto-incrementing sequence for ms={currentMilliseconds}");

            if (currentMilliseconds == 0)
            {
                currentSequenceId = 1;
            }
            else if (streamStore.TryGetValue(streamKey, out var existing) &&
                     existing.Keys.Any(k => k.StartsWith(currentMilliseconds.ToString())))
            {
                currentSequenceId = existing.Keys
                    .Where(k => k.StartsWith(currentMilliseconds.ToString()))
                    .Select(k => int.Parse(k.Split('-')[1]))
                    .Max() + 1;
            }
            else
            {
                currentSequenceId = 0;
            }

            entryId = $"{currentMilliseconds}-{currentSequenceId}";
            Console.WriteLine($"Generated entry ID: {entryId}");
        }
    }

    // Validate that the new ID is strictly greater than the current last entry
    string? lastEntryId = streamStore.TryGetValue(streamKey, out var val) && val.Count > 0
        ? val.Keys.Last()
        : null;

    if (lastEntryId != null)
    {
        long.TryParse(lastEntryId.Split('-')[0], out long lastMs);
        int.TryParse(lastEntryId.Split('-')[1], out int lastSeq);

        if (currentMilliseconds < lastMs ||
            (currentMilliseconds == lastMs && currentSequenceId <= lastSeq))
        {
            return BuildError(
                "The ID specified in XADD is equal or smaller than the target stream top item");
        }
    }

    // Append each field-value pair to the stream entry
    int pairs = 1;
    while (6 + pairs * 2 < args.Length)
    {
        if (!streamStore.ContainsKey(streamKey))
            streamStore[streamKey] = new();

        if (!streamStore[streamKey].ContainsKey(entryId))
            streamStore[streamKey][entryId] = new List<string>();

        streamStore[streamKey][entryId].Add(args[6 + pairs * 2]);

        // Wake up any XREAD BLOCK waiter on this stream key
        _GetOrCreateStreamSignal(streamKey).Release();
        pairs++;
    }

    return BuildBulkString(entryId);
}

// ─── Semaphore helpers ───────────────────────────────────────────────────────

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

// ─── BLPOP ───────────────────────────────────────────────────────────────────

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

    // Add tolerance to account for network/scheduling jitter
    const int jitterMs = 1000;
    int waitMs = timeoutSeconds == 0
        ? Timeout.Infinite
        : Math.Max(1, (int)(timeoutSeconds * 1000) + jitterMs);

    bool signaled = signal.Wait(waitMs);

    if (!signaled)
        return "*-1\r\n"; // Timeout — return null array

    // Re-check after wake-up in case another client already consumed the element
    lock (lockObj)
    {
        if (listStore.ContainsKey(listName) && listStore[listName].Count > 0)
            return _BuildBLPopResponse(listName);
    }

    return "*-1\r\n";
}

// Pops the head element and formats the two-element BLPOP array response
string _BuildBLPopResponse(string listName)
{
    string value = listStore[listName][0];
    listStore[listName].RemoveAt(0);
    return $"*2\r\n{BuildBulkString(listName)}{BuildBulkString(value)}";
}

// ─── RPUSH / LPUSH ──────────────────────────────────────────────────────────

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
            _GetOrCreateSignal(listName).Release();
        }

        return BuildInteger(listStore[listName].Count);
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

        return BuildInteger(listStore[listName].Count);
    }
}

// ─── LLEN / LRANGE / LPOP ───────────────────────────────────────────────────

// LLEN: returns the number of elements in the list
string _GetLen(string[] args)
{
    lock (lockObj)
    {
        return listStore.ContainsKey(args[4])
            ? BuildInteger(listStore[args[4]].Count)
            : BuildInteger(0);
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

        var items = listStore[listName]
            .Skip(startIndex)
            .Take(stopIndex - startIndex + 1);

        return BuildRespArrayRaw(items.Select(v => BuildBulkString(v)));
    }
}

// ─── GET / SET ───────────────────────────────────────────────────────────────

// GET: retrieves a value, removing it if it has expired
string _GetValue(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue)
{
    lock (lockObj)
    {
        // Queue the command if inside a MULTI block
        if (isMultiCommandActive)
        {
            commandQueue.Enqueue(args);
            return BuildSimpleString("QUEUED");
        }

        if (store.TryGetValue(args[4], out (string, DateTime) value))
        {
            if (DateTime.Now > value.Item2 && value.Item2 < DateTime.MaxValue)
                store.Remove(args[4]);
            else
                return BuildBulkString(value.Item1);
        }

        return BuildNullBulkString();
    }
}

// SET: stores a value with optional EX (seconds) or PX (milliseconds) expiry
string _SetValue(string[] args, ref bool isMultiCommandActive, ref Queue<string[]> commandQueue, Socket client)
{
    string result;
    lock (lockObj)
    {
        try
        {
            if (isMultiCommandActive)
            {
                commandQueue.Enqueue(args);
                return BuildSimpleString("QUEUED");
            }

            if (args.Length > 8 && args[8].ToUpper() is "EX" or "PX")
            {
                int delay = int.Parse(args[10]);
                delay = args[8].ToUpper() is "EX" ? delay * 1000 : delay;
                store[args[4]] = (args[6], DateTime.Now.AddMilliseconds(delay));
            }
            else
            {
                var currentClientWatchedKeys = (client is not null && watchedKeys.ContainsKey(client)) ? watchedKeys[client] : new List<string>();
                Console.WriteLine("Current client is watching keys: " + string.Join(", ", currentClientWatchedKeys));

                // modified keys should be marked as dirty if they are being watched by a client different from the current one
                if (watchedKeysState.ContainsKey(args[4]) // -> key is watched
                    && !currentClientWatchedKeys.Contains(args[4]))
                { // -> current client is not watching the key
                    watchedKeysState[args[4]] = true;
                    Console.WriteLine($"Key '{args[4]}' is now dirty due to modification by another client");
                }

                store[args[4]] = (args[6], DateTime.MaxValue);
            }
            result = BuildSimpleString("OK");
        }
        catch (Exception ex)
        {
            Console.WriteLine("Error setting value: " + ex.Message);
            return BuildError("internal error");
        }
    }

    if (role == "master")
        _PropagateToReplicas(args);
    return result;
}

// ─── LPOP ────────────────────────────────────────────────────────────────────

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

            // Return a plain bulk string for a single pop, an array for multiple
            return items.Length > 1
                ? BuildRespArrayRaw(items.Select(v => BuildBulkString(v)))
                : BuildBulkString(items[0]);
        }

        return BuildNullBulkString();
    }
}

readonly record struct EncodedLength(bool IsSpecialEncoding, ulong Value);
readonly record struct ParsedEntry(string Key, string Value, DateTimeOffset? ExpiresAtUtc);