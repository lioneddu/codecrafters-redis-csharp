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
    if (client.Receive(new byte[1024]) > 0)
    {
        client.Send(Encoding.UTF8.GetBytes("+PONG\r\n"));
    }
}