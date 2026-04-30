using codecrafters_redis.src.Commands;
using codecrafters_redis.src.Persistence;
using codecrafters_redis.src.Resp;
using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis.src.Server;

// Holds all mutable state that is local to a single client connection.
// Passed by reference into CommandDispatcher so handlers can read and update it.
public class ClientState
{
    // Whether the client has passed AUTH (always true if no password is configured)
    public bool IsAuthenticated { get; set; }

    // Whether the client is inside a MULTI block
    public bool IsMultiActive { get; set; }

    // Whether the client has entered subscribe mode (SUBSCRIBE was called)
    public bool IsSubscribeMode { get; set; }

    // Commands queued during a MULTI block, executed atomically on EXEC
    public Queue<string[]> CommandQueue { get; } = new();
}

// Owns the receive loop for one connected client socket.
// Reads raw bytes, delegates to CommandDispatcher, and sends the response back.
// Owns the receive loop for one connected client socket.
// Reads raw bytes, delegates to CommandDispatcher, and sends the response back.
public class ClientHandler
{
    private readonly Socket _client;
    private readonly CommandDispatcher _dispatcher;
    private readonly ReplicationManager _repl;
    private readonly PersistenceManager _persistence;
    private readonly ServerConfig _config;

    public ClientHandler(
        Socket client,
        CommandDispatcher dispatcher,
        ReplicationManager repl,
        PersistenceManager persistence,
        ServerConfig config)
    {
        _client = client;
        _dispatcher = dispatcher;
        _repl = repl;
        _persistence = persistence;
        _config = config;
    }

    // Entry point for the background Task spawned by RedisServer.
    public void Run()
    {
        byte[] buffer = new byte[1024];
        ClientState state = new ClientState
        {
            // Use dispatcher.HasPassword (not _config.Password) because the password
            // may have been set at runtime via ACL SETUSER after the server started.
            IsAuthenticated = !_dispatcher.HasPassword
        };

        while (true)
        {
            int bytesRead = _client.Receive(buffer);
            if (bytesRead == 0) break; // Client disconnected

            string raw = Encoding.UTF8.GetString(buffer, 0, bytesRead);
            Console.WriteLine($"[CLIENT] Received: {raw.Trim()}");

            string[] args = raw.Split("\r\n",
                StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            string command = args[2].ToUpper();

            // Determine whether this is a write command for AOF and auth-guard purposes
            bool isWrite = !new[]
            {
                "PING", "ECHO", "GET", "TYPE", "INFO", "KEYS",
                "SUBSCRIBE", "UNSUBSCRIBE", "PUBLISH",
                "ZRANK", "ZRANGE", "ZCARD", "ZSCORE",
                "GEOPOS", "GEODIST", "GEOSEARCH",
                "ACL", "AUTH", "WAIT", "CONFIG", "REPLCONF"
            }.Contains(command);

            // Persist the raw request before handling it
            _persistence.AppendToAof(raw, isWrite);

            // Re-evaluate authentication on every command: the password may have been
            // set via ACL SETUSER after this connection was established, so a client
            // that was pre-authenticated at connect time must be re-checked.
            if (_dispatcher.HasPassword && !state.IsAuthenticated && command != "AUTH")
            {
                string err = RespBuilder.NoAuthError("Authentication required.");
                Console.WriteLine($"[CLIENT] Response: {err.Trim()}");
                _client.Send(Encoding.UTF8.GetBytes(err));
                continue;
            }

            // REPLCONF ACK arrives from a replica — update its offset and send no reply
            if (command == "REPLCONF"
                && args.Length > 4
                && args[4].Equals("ACK", StringComparison.OrdinalIgnoreCase))
            {
                if (int.TryParse(args[6], out int offset))
                    _repl.AcknowledgeReplica(_client, offset);
                continue;
            }

            string response = _dispatcher.Dispatch(args, command, _client, state);
            Console.WriteLine($"[CLIENT] Response: {response.Trim()}");
            _client.Send(Encoding.UTF8.GetBytes(response));

            // After a successful PSYNC, send the empty RDB and register the replica
            if (command == "PSYNC")
            {
                byte[] rdb = ReplicationManager.BuildEmptyRdbFile();
                byte[] header = Encoding.UTF8.GetBytes($"${rdb.Length}\r\n");
                _client.Send(header);
                _client.Send(rdb);
                _repl.RegisterReplica(_client);
            }
        }
    }
}