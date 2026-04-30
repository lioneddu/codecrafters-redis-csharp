using codecrafters_redis.src;
using codecrafters_redis.src.Resp;
using codecrafters_redis.src.Server;
using System.Globalization;
using System.Text;

namespace codecrafters_redis.src.Persistence
{


    // Handles all disk I/O for persistence: loading the RDB snapshot on startup
    // and appending write commands to the AOF file during normal operation.
    public class PersistenceManager
    {
        private readonly ServerConfig _config;
        private readonly DataStore _store;

        public PersistenceManager(ServerConfig config, DataStore store)
        {
            _config = config;
            _store = store;
        }

        // ── Startup ──────────────────────────────────────────────────────────────

        // Called once at startup: loads the RDB file (if configured) and replays
        // the AOF file (if append-only mode is enabled).
        public void LoadOnStartup()
        {
            if (!string.IsNullOrEmpty(_config.RdbDirPath) &&
                !string.IsNullOrEmpty(_config.RdbFilename))
            {
                LoadRdb(Path.Combine(_config.RdbDirPath, _config.RdbFilename));
            }

            if (_config.AppendOnly.Equals("yes", StringComparison.OrdinalIgnoreCase))
                InitAof();
        }

        // ── RDB ──────────────────────────────────────────────────────────────────

        // Parses a Redis 7.x RDB file and loads all unexpired entries into the store.
        public void LoadRdb(string filePath)
        {
            if (!File.Exists(filePath)) return;

            Console.WriteLine($"[INFO] Loading RDB from {filePath}");
            using var fs = File.OpenRead(filePath);
            using var reader = new BinaryReader(fs, Encoding.UTF8, leaveOpen: false);

            // Validate the 9-byte header ("REDIS0011")
            byte[] header = reader.ReadBytes(9);
            if (header.Length != 9 || Encoding.ASCII.GetString(header) != "REDIS0011")
                throw new InvalidDataException("Invalid or unsupported RDB header.");

            var entries = new List<(string Key, string Value, DateTimeOffset? Expiry)>();

            while (reader.BaseStream.Position < reader.BaseStream.Length)
            {
                byte opCode = reader.ReadByte();

                if (opCode == 0xFA) { ReadRdbString(reader); ReadRdbString(reader); continue; } // aux field
                if (opCode == 0xFE) { ReadRdbLength(reader); continue; }                        // select db
                if (opCode == 0xFB) { ReadRdbLength(reader); ReadRdbLength(reader); continue; } // resize db
                if (opCode == 0xFF) { reader.ReadBytes(8); break; }                             // EOF + checksum

                DateTimeOffset? expiry = null;
                byte valType;

                if (opCode == 0xFC)
                {
                    // Expiry in milliseconds (8 bytes, little-endian)
                    expiry = DateTimeOffset.FromUnixTimeMilliseconds((long)reader.ReadUInt64());
                    valType = reader.ReadByte();
                }
                else if (opCode == 0xFD)
                {
                    // Expiry in seconds (4 bytes, little-endian)
                    expiry = DateTimeOffset.FromUnixTimeSeconds(reader.ReadUInt32());
                    valType = reader.ReadByte();
                }
                else
                {
                    valType = opCode;
                }

                if (valType != 0x00)
                    throw new NotSupportedException($"Unsupported RDB value type 0x{valType:X2}");

                string key = ReadRdbString(reader);
                string value = ReadRdbString(reader);
                entries.Add((key, value, expiry));
            }

            foreach (var (key, value, expiry) in entries)
            {
                _store.Load(key, value, expiry?.DateTime ?? DateTime.MaxValue);
                Console.WriteLine($"[RDB] Loaded key='{key}' expiry={expiry?.ToString() ?? "none"}");
            }
        }

        // ── AOF ──────────────────────────────────────────────────────────────────

        // Initialises AOF on startup: either replays an existing AOF or creates a fresh one.
        private void InitAof()
        {
            string aofDir = Path.Combine(_config.RdbDirPath, _config.AppendDirName);
            string manifestPath = Path.Combine(aofDir, _config.AppendFilename + ".manifest");
            string defaultAof = Path.Combine(aofDir, _config.AppendFilename + ".1.incr.aof");

            Console.WriteLine($"[INFO] AOF enabled — dir={aofDir} fsync={_config.AppendFsync}");

            if (Directory.Exists(aofDir) && File.Exists(manifestPath))
            {
                ReplayAof(aofDir, manifestPath);
            }
            else
            {
                Directory.CreateDirectory(aofDir);
                File.Create(defaultAof).Close();
                File.WriteAllLines(manifestPath,
                    new[] { $"file {_config.AppendFilename}.1.incr.aof seq 1 type i" });
            }
        }

        // Reads the manifest to find the AOF file, then replays every command in it.
        private void ReplayAof(string aofDir, string manifestPath)
        {
            string manifest = File.ReadAllText(manifestPath);
            string firstLine = manifest.Split('\n')[0];

            // Manifest line format: "file appendonly.aof.1.incr.aof seq 1 type i"
            string aofFile = firstLine
                .Substring(firstLine.IndexOf("file ") + 5)
                .Trim()
                .Split(' ')[0];

            string aofPath = Path.Combine(aofDir, aofFile);
            string aofText = File.ReadAllText(aofPath);

            var commands = RespParser.ParseResp(aofText);
            Console.WriteLine($"[AOF] Replaying {commands.Count} commands from {aofFile}");

            foreach (var tokens in commands)
            {
                Console.WriteLine($"[AOF] Replay: {tokens[2]}");
                // AOF replay re-uses the same command handler; auth is bypassed
                AofReplayCommand?.Invoke(tokens.ToArray());
            }
        }

        // Called by CommandDispatcher to replay a single AOF command during startup.
        // Wired up in Program.cs after all components are created.
        public Action<string[]>? AofReplayCommand { get; set; }

        // Appends a raw RESP request to the AOF file if persistence is enabled.
        // The write policy is controlled by AppendFsync:
        //   "always"  — write on every command
        //   "everysec" — write probabilistically (~10 % of commands, approximates once-per-second)
        public void AppendToAof(string rawRequest, bool isWriteCommand)
        {
            if (!_config.AppendOnly.Equals("yes", StringComparison.OrdinalIgnoreCase))
                return;

            bool shouldWrite =
                isWriteCommand && (
                    _config.AppendFsync.Equals("always", StringComparison.OrdinalIgnoreCase) ||
                    (_config.AppendFsync.Equals("everysec", StringComparison.OrdinalIgnoreCase)
                     && new Random().NextDouble() < 0.1));

            if (!shouldWrite) return;

            string manifestPath = Path.Combine(
                _config.RdbDirPath, _config.AppendDirName,
                _config.AppendFilename + ".manifest");

            if (!File.Exists(manifestPath)) return;

            try
            {
                string manifest = File.ReadAllText(manifestPath);
                string firstLine = manifest.Split('\n')[0];
                string aofFile = firstLine
                    .Substring(firstLine.IndexOf("file ") + 5)
                    .Trim()
                    .Split(' ')[0];

                string aofPath = Path.Combine(_config.RdbDirPath, _config.AppendDirName, aofFile);
                File.AppendAllText(aofPath, rawRequest, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[AOF] Write error: {ex.Message}");
            }
        }

        // ── RDB binary helpers ───────────────────────────────────────────────────

        private static string ReadRdbString(BinaryReader reader)
        {
            var enc = ReadEncodedLength(reader);

            if (!enc.IsSpecial)
            {
                byte[] bytes = reader.ReadBytes((int)enc.Value);
                return Encoding.UTF8.GetString(bytes);
            }

            return enc.Value switch
            {
                0 => reader.ReadSByte().ToString(CultureInfo.InvariantCulture),
                1 => reader.ReadInt16().ToString(CultureInfo.InvariantCulture),
                2 => reader.ReadInt32().ToString(CultureInfo.InvariantCulture),
                3 => throw new NotSupportedException("LZF-compressed strings are not supported."),
                _ => throw new InvalidDataException("Invalid RDB string encoding.")
            };
        }

        private static ulong ReadRdbLength(BinaryReader reader) =>
            ReadEncodedLength(reader).Value;

        private static (bool IsSpecial, ulong Value) ReadEncodedLength(BinaryReader reader)
        {
            byte b = reader.ReadByte();
            byte top2 = (byte)(b >> 6);

            return top2 switch
            {
                0b00 => (false, (ulong)(b & 0x3F)),
                0b01 => (false, (ulong)(((b & 0x3F) << 8) | reader.ReadByte())),
                0b10 => (false, ReadUInt32BE(reader)),
                0b11 => (true, (ulong)(b & 0x3F)),
                _ => throw new InvalidDataException("Invalid RDB length encoding.")
            };
        }

        private static ulong ReadUInt32BE(BinaryReader reader)
        {
            byte[] b = reader.ReadBytes(4);
            return ((uint)b[0] << 24) | ((uint)b[1] << 16) | ((uint)b[2] << 8) | b[3];
        }
    }
}