using codecrafters_redis.src.Commands;
using codecrafters_redis.src.Persistence;
using System.Net;
using System.Net.Sockets;

namespace codecrafters_redis.src.Server;

// Owns the TcpListener and the accept loop.
// Each accepted connection is handed off to a ClientHandler running on a thread-pool thread.
public class RedisServer
{
    private readonly ServerConfig _config;
    private readonly CommandDispatcher _dispatcher;
    private readonly ReplicationManager _repl;
    private readonly PersistenceManager _persistence;

    private TcpListener? _listener;

    public RedisServer(
        ServerConfig config,
        CommandDispatcher dispatcher,
        ReplicationManager repl,
        PersistenceManager persistence)
    {
        _config = config;
        _dispatcher = dispatcher;
        _repl = repl;
        _persistence = persistence;
    }

    // Starts listening, kicks off the replica handshake if needed, then
    // enters the accept loop (blocking until the process exits).
    public void Start()
    {
        _listener = new TcpListener(IPAddress.Any, _config.Port);
        _listener.Start();

        Console.WriteLine($"[INFO] Role:  {_config.Role}");
        Console.WriteLine($"[INFO] Port:  {_config.Port}");
        if (_config.Role == "slave")
            Console.WriteLine($"[INFO] Master: {_config.MasterHost}:{_config.MasterPort}");

        // Wire the replica propagated-command callback now that all components are ready
        _repl.OnPropagatedCommand = (args, command, socket) =>
        {
            var dummy = new ClientState { IsAuthenticated = true };
            _dispatcher.Dispatch(args, command, socket, dummy);
        };

        // Connect to master in the background if we are a replica
        if (_config.Role == "slave")
            Task.Run(() => _repl.ConnectToMasterAsync());

        // Accept loop — each client runs on its own thread-pool task
        while (true)
        {
            Socket client = _listener.AcceptSocket();
            Task.Run(() => new ClientHandler(client, _dispatcher, _repl, _persistence, _config).Run());
        }
    }
}