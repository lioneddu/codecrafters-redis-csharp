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
                _ => "-ERR unknown command\r\n"
            };

        Console.WriteLine($"Response {response}");
        client.Send(Encoding.UTF8.GetBytes(response));
    }
}