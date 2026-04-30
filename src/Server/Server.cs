// ── Parse configuration from CLI arguments ───────────────────────────────────
using codecrafters_redis.src;
using codecrafters_redis.src.Commands;
using codecrafters_redis.src.Persistence;
using codecrafters_redis.src.PubSub;
using codecrafters_redis.src.Server;


ServerConfig config = ServerConfig.FromArgs(args);

// ── Build all components bottom-up ──────────────────────────────────────────
var store = new DataStore();
var repl = new ReplicationManager(config);
var pubSub = new PubSubManager();
var dispatcher = new CommandDispatcher(config, store, repl, pubSub);
var persistence = new PersistenceManager(config, store);

// Wire the AOF replay callback: during startup, replayed commands go through
// the dispatcher with a privileged (pre-authenticated) ClientState
persistence.AofReplayCommand = tokens =>
{
    var dummy = new ClientState { IsAuthenticated = true };
    dispatcher.Dispatch(tokens, tokens[2].ToUpper(), null, dummy);
};

// ── Load persisted data before accepting connections ─────────────────────────
persistence.LoadOnStartup();

// ── Start the server (blocking) ──────────────────────────────────────────────
var server = new RedisServer(config, dispatcher, repl, persistence);
server.Start();