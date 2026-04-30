using codecrafters_redis.src.Resp;
using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis.src.PubSub
{
    // Manages the channel → subscriber mapping and handles SUBSCRIBE / UNSUBSCRIBE / PUBLISH.
    public class PubSubManager
    {
        private readonly object _lock = new();
        private readonly Dictionary<string, List<Socket>> _subscribers = new();

        // Subscribes the client socket to the channel.
        // Returns the total number of channels the client is now subscribed to.
        public int Subscribe(string channel, Socket client)
        {
            lock (_lock)
            {
                if (!_subscribers.ContainsKey(channel))
                    _subscribers[channel] = new List<Socket>();

                if (!_subscribers[channel].Contains(client))
                    _subscribers[channel].Add(client);

                return CountClientSubscriptions(client);
            }
        }

        // Unsubscribes the client socket from the channel.
        // Returns the number of channels the client is still subscribed to.
        public int Unsubscribe(string channel, Socket client)
        {
            lock (_lock)
            {
                if (_subscribers.TryGetValue(channel, out var list))
                    list.Remove(client);

                return CountClientSubscriptions(client);
            }
        }

        // Delivers message to every subscriber of channel.
        // Returns the number of clients that received the message.
        public int Publish(string channel, string message)
        {
            List<Socket> recipients;

            lock (_lock)
            {
                if (!_subscribers.TryGetValue(channel, out var list)) return 0;
                recipients = list.ToList(); // snapshot to avoid holding lock during send
            }

            byte[] payload = Encoding.UTF8.GetBytes(RespBuilder.Array("message", channel, message));

            foreach (Socket client in recipients)
            {
                try { client.Send(payload); }
                catch { /* client may have disconnected */ }
            }

            return recipients.Count;
        }

        // Returns the number of channels socket <client> is currently subscribed to.
        private int CountClientSubscriptions(Socket client)
        {
            // Called under _lock already
            return _subscribers.Values.Count(list => list.Contains(client));
        }
    }
}