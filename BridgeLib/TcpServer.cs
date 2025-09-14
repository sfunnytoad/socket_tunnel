using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class TcpServer : IDisposable
    {
        Config _config;
        Socket? _socket;
        object _lock = new object();
        HashSet<TcpChannel>? _channels = new HashSet<TcpChannel>();

        public Config config => _config;

        public TcpServer(Config config)
        {
            _config = config;
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            _socket.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
            _socket.Listen();
        }

        public void Dispose()
        {
            _socket?.Dispose();
            _socket = null;

            HashSet<TcpChannel>? originalChannels;
            lock (_lock)
            {
                originalChannels = _channels;
                _channels = null;
            }

            if (originalChannels != null)
            {
                foreach (var c in originalChannels)
                    c.Dispose();
            }
        }

        public async Task run()
        {
            for (; ;)
            {
                var clientSocket = await _socket!.AcceptAsync();

                try
                {
                    var channel = new TcpChannel(this, clientSocket);
                    lock (_lock)
                        _channels!.Add(channel);
                    channel.start();
                    clientSocket = null;
                }
                catch (Exception ex)
                {
                    Console.WriteLine(ex.ToString());
                }
                finally
                {
                    clientSocket?.Dispose();
                }
            }
        }

        public void removeChannel(TcpChannel channel)
        {
            lock (_lock)
                _channels?.Remove(channel);
        }
    }
}
