using codecrafters_redis.src.Resp;
using codecrafters_redis.src.Server;
using System.Net.Sockets;
using System.Text;

// Manages the replication state for both master and replica roles.
//
// As master: tracks connected replicas and their acknowledged offsets,
//            propagates write commands, and handles WAIT.
// As replica: performs the handshake with the master and processes
//             propagated commands in a background task.
public class ReplicationManager
{
    private readonly ServerConfig _config;

    // Master offset advances each time a write is propagated to replicas
    private int _masterReplOffset;

    // Maps each connected replica socket to its last acknowledged byte offset
    private readonly Dictionary<Socket, int> _replicaOffsets = new();

    private readonly object _lock = new();

    // Called by CommandDispatcher when a replica sends REPLCONF ACK <offset>
    public Action<string[], Socket>? OnReplicaAck { get; set; }

    // Called by the replica loop to replay propagated commands
    public Action<string[], string, Socket>? OnPropagatedCommand { get; set; }

    public ReplicationManager(ServerConfig config)
    {
        _config = config;
    }

    // ── Master side ──────────────────────────────────────────────────────────

    // Registers a newly connected replica socket (called after PSYNC).
    public void RegisterReplica(Socket socket)
    {
        lock (_lock)
        {
            _replicaOffsets[socket] = 0;
            Console.WriteLine($"[REPL] Replica registered. Total: {_replicaOffsets.Count}");
        }
    }

    // Updates the acknowledged offset for a replica (called on REPLCONF ACK).
    public void AcknowledgeReplica(Socket socket, int offset)
    {
        lock (_lock)
        {
            if (_replicaOffsets.ContainsKey(socket))
                _replicaOffsets[socket] = offset;
        }
    }

    // Propagates a write command to all registered replicas.
    // args layout: [*, count, cmd, $, len, arg1, $, len, arg2, ...]
    public void PropagateToReplicas(string[] args)
    {
        // Rebuild the RESP array from the parsed token list
        var parts = new List<string>();
        for (int i = 2; i < args.Length; i += 2)
            parts.Add(args[i]);

        string payload = RespBuilder.Array(parts.ToArray());
        byte[] bytes = Encoding.UTF8.GetBytes(payload);

        lock (_lock)
        {
            foreach (Socket replica in _replicaOffsets.Keys)
            {
                try
                {
                    replica.Send(bytes);
                    Console.WriteLine($"[REPL] Propagated to replica: {payload.Trim()}");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[REPL] Failed to propagate: {ex.Message}");
                }
            }

            _masterReplOffset += bytes.Length;
            Console.WriteLine($"[REPL] Master offset: {_masterReplOffset}");
        }
    }

    // Sends REPLCONF GETACK * to all replicas and waits until <required> of them
    // have confirmed an offset >= the current master offset, or the timeout expires.
    // Returns the number of replicas that are in sync.
    public int Wait(int required, int timeoutMs)
    {
        int target;
        lock (_lock) { target = _masterReplOffset; }

        // If nothing has been written yet, all replicas are trivially in sync
        if (target == 0)
        {
            lock (_lock) return _replicaOffsets.Count;
        }

        // Ask every replica for its current offset
        byte[] getAck = Encoding.UTF8.GetBytes(RespBuilder.Array("REPLCONF", "GETACK", "*"));
        lock (_lock)
        {
            foreach (Socket r in _replicaOffsets.Keys)
            {
                try { r.Send(getAck); }
                catch { /* replica may have disconnected */ }
            }
        }

        // Poll until enough ACKs arrive or timeout expires
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs == 0 ? int.MaxValue : timeoutMs);
        while (DateTime.UtcNow < deadline)
        {
            lock (_lock)
            {
                int synced = _replicaOffsets.Values.Count(o => o >= target);
                if (synced >= required) return synced;
            }
            Thread.Sleep(50);
        }

        lock (_lock) return _replicaOffsets.Values.Count(o => o >= target);
    }

    // Returns the current master replication offset.
    public int MasterReplOffset
    {
        get { lock (_lock) return _masterReplOffset; }
    }

    // ── Replica side ─────────────────────────────────────────────────────────

    // Connects to the master, performs the full PSYNC handshake, then enters
    // the propagated-command receive loop. Runs on a background Task.
    public async Task ConnectToMasterAsync()
    {
        Console.WriteLine($"[REPL] Connecting to master {_config.MasterHost}:{_config.MasterPort}");

        using var tcp = new TcpClient();
        await tcp.ConnectAsync(_config.MasterHost, int.Parse(_config.MasterPort));
        NetworkStream stream = tcp.GetStream();

        // ── Handshake ────────────────────────────────────────────────────────

        async Task Send(string msg) =>
            await stream.WriteAsync(Encoding.UTF8.GetBytes(msg));

        // Reads a single \r\n-terminated line from the stream
        async Task<string> ReadLine()
        {
            var buf = new List<byte>();
            byte[] one = new byte[1];
            while (true)
            {
                await stream.ReadExactlyAsync(one);
                buf.Add(one[0]);
                if (buf.Count >= 2 && buf[^2] == '\r' && buf[^1] == '\n')
                    return Encoding.UTF8.GetString(buf.ToArray());
            }
        }

        // Step 1: PING
        await Send(RespBuilder.Array("PING"));
        Console.WriteLine($"[REPL] Master PING reply: {(await ReadLine()).Trim()}");

        // Step 2a: REPLCONF listening-port
        await Send(RespBuilder.Array("REPLCONF", "listening-port", _config.Port.ToString()));
        Console.WriteLine($"[REPL] Master REPLCONF 1 reply: {(await ReadLine()).Trim()}");

        // Step 2b: REPLCONF capa
        await Send(RespBuilder.Array("REPLCONF", "capa", "psync2"));
        Console.WriteLine($"[REPL] Master REPLCONF 2 reply: {(await ReadLine()).Trim()}");

        // Step 3: PSYNC — master replies with "+FULLRESYNC <id> <offset>"
        await Send(RespBuilder.Array("PSYNC", "?", "-1"));
        string fullresync = (await ReadLine()).Trim();
        Console.WriteLine($"[REPL] Master PSYNC reply: {fullresync}");

        // Skip the RDB file: read $<length> header, then consume exactly that many bytes
        string rdbHeader = (await ReadLine()).Trim();
        int rdbLength = int.Parse(rdbHeader.TrimStart('$'));
        Console.WriteLine($"[REPL] Skipping RDB ({rdbLength} bytes)");

        byte[] rdbSink = new byte[rdbLength];
        int rdbRead = 0;
        while (rdbRead < rdbLength)
        {
            int n = await stream.ReadAsync(rdbSink, rdbRead, rdbLength - rdbRead);
            if (n == 0) return;
            rdbRead += n;
        }

        Console.WriteLine("[REPL] Handshake complete — listening for propagated commands");

        // ── Propagated command receive loop ──────────────────────────────────

        int replOffset = 0;
        var pending = new List<byte>();
        byte[] chunk = new byte[4096];

        while (true)
        {
            int n = await stream.ReadAsync(chunk);
            if (n == 0) break;

            pending.AddRange(chunk.Take(n));

            // Extract every complete RESP array from the pending buffer
            while (true)
            {
                string buf = Encoding.UTF8.GetString(pending.ToArray());
                if (!buf.StartsWith('*')) break;

                string[] lines = buf.Split("\r\n");
                if (lines.Length < 2) break;
                if (!int.TryParse(lines[0].TrimStart('*'), out int argCount)) break;

                int totalLines = 1 + argCount * 2;
                if (lines.Length < totalLines + 1) break;

                string[] cmdArgs = lines.Take(totalLines).ToArray();
                string command = cmdArgs[2].ToUpper();

                int consumedBytes = Encoding.UTF8.GetByteCount(
                    string.Join("\r\n", lines.Take(totalLines))) + 2;

                bool isGetAck = command == "REPLCONF"
                    && cmdArgs.Length > 4
                    && cmdArgs[4].Equals("GETACK", StringComparison.OrdinalIgnoreCase);

                if (isGetAck)
                {
                    // Reply with the bytes processed so far (before counting this GETACK)
                    string ack = RespBuilder.Array("REPLCONF", "ACK", replOffset.ToString());
                    await stream.WriteAsync(Encoding.UTF8.GetBytes(ack));
                    Console.WriteLine($"[REPL] Sent ACK {replOffset}");
                    replOffset += consumedBytes;
                }
                else
                {
                    // Replay the command through the shared handler
                    OnPropagatedCommand?.Invoke(cmdArgs, command, tcp.Client);
                    replOffset += consumedBytes;
                    Console.WriteLine($"[REPL] Applied '{command}' — offset {replOffset}");
                }

                pending.RemoveRange(0, consumedBytes);
            }
        }
    }

    // Builds the hardcoded empty RDB file used in PSYNC responses.
    // Must stay as byte[] — converting to string would corrupt non-UTF-8 bytes.
    public static byte[] BuildEmptyRdbFile()
    {
        const string hex =
            "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2";
        byte[] bytes = new byte[hex.Length / 2];
        for (int i = 0; i < hex.Length; i += 2)
            bytes[i / 2] = Convert.ToByte(hex.Substring(i, 2), 16);
        return bytes;
    }
}