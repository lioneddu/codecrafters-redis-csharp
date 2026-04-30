using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace codecrafters_redis.src.Resp
{
    public class RespBuilder
    {
        // Encodes a single bulk string: $<len>\r\n<value>\r\n
        public static string BulkString(string value) =>
            $"${value.Length}\r\n{value}\r\n";

        // Null bulk string: $-1\r\n  (key not found / nil)
        public static string NullBulkString() => "$-1\r\n";

        // Null array: *-1\r\n  (no result, e.g. BLPOP timeout)
        public static string NullArray() => "*-1\r\n";

        // Empty array: *0\r\n
        public static string EmptyArray() => "*0\r\n";

        // Integer reply: :<value>\r\n
        public static string Integer(int value) => $":{value}\r\n";

        // Simple string (status reply): +<value>\r\n
        public static string SimpleString(string value) => $"+{value}\r\n";

        // Generic error: -ERR <message>\r\n
        public static string Error(string message) => $"-ERR {message}\r\n";

        // Authentication error: -WRONGPASS <message>\r\n
        public static string WrongPassError(string message) => $"-WRONGPASS {message}\r\n";

        // Not-authenticated error: -NOAUTH <message>\r\n
        public static string NoAuthError(string message) => $"-NOAUTH {message}\r\n";

        // Encodes a RESP array where each element is encoded as a bulk string.
        // Used both for multi-bulk server responses and for building client commands
        // during the replication handshake.
        public static string Array(params string[] parts)
        {
            var sb = new StringBuilder();
            sb.Append($"*{parts.Length}\r\n");
            foreach (string part in parts)
                sb.Append(BulkString(part));
            return sb.ToString();
        }

        // Encodes a RESP array from pre-serialized RESP elements.
        // Use when the array items are themselves arrays or bulk strings built elsewhere.
        public static string ArrayRaw(IEnumerable<string> rawItems)
        {
            var items = rawItems.ToList();
            return $"*{items.Count}\r\n" + string.Join("", items);
        }
    }
}
