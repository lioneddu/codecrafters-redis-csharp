using System.Net;
using System.Net.Sockets;
using System.Text;

// You can use print statements as follows for debugging, they'll be visible when running tests.
Console.WriteLine("Logs from your program will appear here!");

// Uncomment the code below to pass the first stage
TcpListener server = new TcpListener(IPAddress.Any, 6379);
server.Start();


while (true)
{
    Socket client = server.AcceptSocket();
    Task.Run(() => HandleClient(client));


}

void HandleClient(Socket client)
{
    byte[] buffer = new byte[1024];
    Dictionary<string, string> store = new Dictionary<string, string>();

    while (true)
    {
        int bytesRead = client.Receive(buffer);
        if (bytesRead == 0) break; // Client disconnected

        string request = Encoding.UTF8.GetString(buffer, 0, bytesRead);

        Console.WriteLine($"Request :{request}");

        string[] args =
            [..request.Split("\r\n", StringSplitOptions.RemoveEmptyEntries |
                                     StringSplitOptions.TrimEntries)];

        string command = args[2];
        string response =
            command switch
            {
                "PING" => "+PONG\r\n",
                "ECHO" => $"${args[4].Length}\r\n{args[4]}\r\n",
                "GET" => _GetValue(store, args),
                "SET" => _SetValue(store, args),
                _ => "-ERR unknown command\r\n"
            };

        Console.WriteLine($"Response {response}");
        client.Send(Encoding.UTF8.GetBytes(response));
    }
}

static string _GetValue(Dictionary<string, string> store, string[] args)
{
    return store.TryGetValue(args[4], out string value) ? $"${value.Length}\r\n{value}\r\n" : "$-1\r\n";
}

static string _SetValue(Dictionary<string, string> store, string[] args)
{
    try
    {
        store[args[4]] = args[6];
        if(args.Length > 8 && (args[8].ToUpper() is "EX" or "PX"))
        {
            int delay = int.Parse(args[10]);
            Console.WriteLine("delay: " + args[10]);
            delay = args[8].ToUpper() is "EX" ? delay * 1000 : delay;
            Console.WriteLine(delay);
            Task.Delay(delay).ContinueWith(_ => {
                store.Remove(args[4]);
                Console.WriteLine("Removed: " + args[4]);
            });
        }
    }
    catch
    {
        Console.WriteLine("Error setting value");
    }

    return "+OK\r\n";
}