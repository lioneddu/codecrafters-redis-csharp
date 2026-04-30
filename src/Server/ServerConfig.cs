namespace codecrafters_redis.src.Server
{
    public record ServerConfig
    {
        public int Port { get; init; } = 6379;
        public string Role { get; init; } = "master";
        public string MasterHost { get; init; } = string.Empty;
        public string MasterPort { get; init; } = string.Empty;
        public string MasterReplId { get; init; } = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
        public string RdbDirPath { get; init; } = "/app";
        public string RdbFilename { get; init; } = string.Empty;
        public string AppendOnly { get; init; } = "no";
        public string AppendDirName { get; init; } = "appendonlydir";
        public string AppendFilename { get; init; } = "appendonly.aof";
        public string AppendFsync { get; init; } = "everysec";
        public string Password { get; init; } = string.Empty;

        // Parses the raw args array passed to Main and returns a fully populated config.
        public static ServerConfig FromArgs(string[] args)
        {
            // Start from defaults and overwrite only what is present in args
            string role = "master";
            string masterHost = string.Empty;
            string masterPort = string.Empty;
            int port = 6379;
            string rdbDir = "/app";
            string rdbFile = string.Empty;
            string appendOnly = "no";
            string appendDir = "appendonlydir";
            string appendFile = "appendonly.aof";
            string appendFsync = "everysec";
            string password = string.Empty;

            if (args == null || args.Length == 0)
                return Build();

            for (int i = 0; i < args.Length; i++)
            {
                bool hasNext = i + 1 < args.Length;

                switch (args[i].ToLower())
                {
                    case "--port":
                        if (hasNext && int.TryParse(args[++i], out int p))
                            port = p;
                        break;

                    case "--dir":
                        if (hasNext) rdbDir = args[++i];
                        break;

                    case "--dbfilename":
                        if (hasNext) rdbFile = args[++i];
                        break;

                    case "--appendonly":
                        if (hasNext) appendOnly = args[++i];
                        break;

                    case "--appenddirname":
                        if (hasNext) appendDir = args[++i];
                        break;

                    case "--appendfilename":
                        if (hasNext) appendFile = args[++i];
                        break;

                    case "--appendfsync":
                        if (hasNext) appendFsync = args[++i];
                        break;

                    case "--requirepass":
                        if (hasNext) password = args[++i];
                        break;

                    case "--replicaof":
                        if (!hasNext) break;
                        string next = args[++i];
                        var parts = next.Split(' ');
                        if (parts.Length == 2)
                        {
                            // Format: --replicaof "127.0.0.1 6379"  (single quoted arg, used by codecrafters runner)
                            masterHost = parts[0];
                            masterPort = parts[1];
                        }
                        else if (i + 1 < args.Length)
                        {
                            // Format: --replicaof 127.0.0.1 6379  (two separate args, standard Redis format)
                            masterHost = next;
                            masterPort = args[++i];
                        }
                        role = "slave";
                        break;
                }
            }

            return Build();

            // Captures all locals into the immutable record
            ServerConfig Build() => new()
            {
                Port = port,
                Role = role,
                MasterHost = masterHost,
                MasterPort = masterPort,
                RdbDirPath = rdbDir,
                RdbFilename = rdbFile,
                AppendOnly = appendOnly,
                AppendDirName = appendDir,
                AppendFilename = appendFile,
                AppendFsync = appendFsync,
                Password = password,
            };
        }
    }
}
