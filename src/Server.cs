using System.Net;
using System.Net.Sockets;
using System.Text;

// You can use print statements as follows for debugging, they'll be visible when running tests.
Console.WriteLine("Logs from your program will appear here!");

// Uncomment the code below to pass the first stage
TcpListener server = new TcpListener(IPAddress.Any, 6379);
server.Start();

ManualResetEvent blockEvent = new ManualResetEvent(false);

while (true)
{
    Socket client = server.AcceptSocket();
    Task.Run(() => HandleClient(client));


}

void HandleClient(Socket client)
{
    byte[] buffer = new byte[1024];
    Dictionary<string, (string, DateTime)> store = new Dictionary<string, (string, DateTime)>();
    Dictionary<string, List<string>> listStore = new Dictionary<string, List<string>>();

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
                "RPUSH" => _PushValue(listStore, args),
                "LPUSH" => _PushHeadValue(listStore, args),
                "LRANGE" => _GetRange(listStore, args),
                "LLEN" => listStore.ContainsKey(args[4]) ? $":{listStore[args[4]].Count}\r\n" : ":0\r\n",
                "LPOP" => _PopValue(listStore, args),
                "BLPOP" => _BlockAndPopValue(listStore, args),
                "SET" => _SetValue(store, args),
                _ => "-ERR unknown command\r\n"
            };

        Console.WriteLine($"Response {response}");
        client.Send(Encoding.UTF8.GetBytes(response));
    }
}

string _BlockAndPopValue(Dictionary<string, List<string>> listStore, string[] args)
{
    string listName = args[4];
    bool isValidList = listStore.ContainsKey(listName) && listStore[listName].Count > 0;
    int timeout = args.Length > 5 ? int.Parse(args[6]) : 0;

    if (!isValidList || timeout == 0)
    {
        //wait for an item to be added to the list
        blockEvent.WaitOne();
        string value = _PopValue(listStore, args).Split("\r\n")[1];
        Console.WriteLine($"Value: {value}");
        return $"*2\r\n${listName.Length}\r\n{listName}\r\n${value.Length}\r\n{value}\r\n";
        //return "*0\r\n";
    }
    else
    {
        blockEvent.WaitOne(timeout * 1000);
        string value = _PopValue(listStore, args);

        if (value != "$-1\r\n")
        {
            value = value.Split("\r\n")[1];
            return $"*2\r\n${listName.Length}\r\n{listName}\r\n${value.Length}\r\n{value}\r\n";
        }

        return "*-1\r\n";


    }
}

string _PushHeadValue(Dictionary<string, List<string>> listStore, string[] args)
{
    string listName = args[4];

    if (!listStore.ContainsKey(listName))
    {
        listStore[listName] = new List<string>();
    }

    for (int i = 0; i < args.Length - 5; i += 2)
    {
        listStore[listName] = listStore[listName].Prepend(args[6 + i]).ToList();
    }
    return $":{listStore[listName].Count}\r\n";
}

string _GetRange(Dictionary<string, List<string>> listStore, string[] args)
{
    string listName = args[4];
    int startIndex = args.Length > 5 ? int.Parse(args[6]) : 0;
    int stopIndex = args.Length > 7 ? int.Parse(args[8]) : -1;

    bool isValidList = listStore.ContainsKey(listName);

    int listLength = isValidList ? listStore[listName].Count : 0;

    if (startIndex < 0)
    {
        if (Math.Abs(startIndex) > listLength)
        {
            startIndex = 0;
        }
        else
        {
            startIndex = startIndex + listLength;
        }

    }

    if (stopIndex < 0)
    {
        if (Math.Abs(stopIndex) > listLength)
        {
            stopIndex = 0;
        }
        else
        {
            stopIndex = stopIndex + listLength;
        }

    }

    bool isInvalidStartIndex = (isValidList && (startIndex < 0 || startIndex >= listLength || startIndex > stopIndex));

    stopIndex = (isValidList && stopIndex >= listLength) ? listLength : stopIndex;

    if (!isValidList || isInvalidStartIndex)
    {
        return $"*0\r\n";
    }

    string[] listValues = listStore[listName].Skip(startIndex).Take(stopIndex - startIndex + 1).ToArray();
    return $"*{listValues.Length}\r\n" + string.Join("", listValues.Select(v => $"${v.Length}\r\n{v}\r\n"));
}

string _PushValue(Dictionary<string, List<string>> listStore, string[] args)
{
    string listName = args[4];

    if (!listStore.ContainsKey(listName))
    {
        listStore[listName] = new List<string>();
    }

    for (int i = 0; i < args.Length - 5; i += 2)
    {
        listStore[listName].Add(args[6 + i]);
        blockEvent.Set();
    }
    return $":{listStore[listName].Count}\r\n";
}

static string _GetValue(Dictionary<string, (string, DateTime)> store, string[] args)
{
    if (store.TryGetValue(args[4], out (string, DateTime) value))
    {
        if (DateTime.Now > value.Item2 && value.Item2 < DateTime.MaxValue)
        {
            store.Remove(args[4]);
        }
        else
        {
            return $"${value.Item1.Length}\r\n{value.Item1}\r\n";
        }
    }

    return "$-1\r\n";
}

static string _SetValue(Dictionary<string, (string, DateTime)> store, string[] args)
{
    try
    {

        if (args.Length > 8 && (args[8].ToUpper() is "EX" or "PX"))
        {
            int delay = int.Parse(args[10]);
            Console.WriteLine("delay: " + args[10]);
            delay = args[8].ToUpper() is "EX" ? delay * 1000 : delay;
            Console.WriteLine(delay);
            store[args[4]] = (args[6], DateTime.Now.AddMilliseconds(delay));
        }
        else
        {
            store[args[4]] = (args[6], DateTime.MaxValue);
        }
    }
    catch
    {
        Console.WriteLine("Error setting value");
    }

    return "+OK\r\n";
}

static string _PopValue(Dictionary<string, List<string>> listStore, string[] args)
{
    bool isValidList = listStore.ContainsKey(args[4]) && listStore[args[4]].Count > 0;
    int elementCount = args.Length > 5 ? int.Parse(args[6]) : 1;
    if (isValidList)
    {
        string[] items = listStore[args[4]].Take(elementCount).ToArray();
        listStore[args[4]].RemoveRange(0, elementCount);
        if (items.Length > 1)
        {
            return $"*{items.Length}\r\n" + string.Join("", items.Select(v => $"${v.Length}\r\n{v}\r\n"));
        }
        else
        {
            return $"${items[0].Length}\r\n{items[0]}\r\n";
        }
    }

    return "$-1\r\n";
}