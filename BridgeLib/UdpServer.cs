using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class UdpServer : IDisposable
    {
        Config _config;
        Socket? _socket;
        object _lock = new object();
        Dictionary<EndPoint, UdpChannel>? _channels = new Dictionary<EndPoint, UdpChannel>();

        public Config config => _config;

        public UdpServer(Config config)
        {
            _config = config;
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _socket.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
        }

        public void Dispose()
        {
            _socket?.Dispose();
            _socket = null;

            Dictionary<EndPoint, UdpChannel>? originalChannels;
            lock (_lock)
            {
                originalChannels = _channels;
                _channels = null;
            }

            if (originalChannels != null)
            {
                foreach (var c in originalChannels.Values)
                    c.Dispose();
            }
        }

        public async Task run()
        {
            var buffer = new byte[UdpChannel.headerSize + _config.mtu];
            int receiveOffset = _config.isEncryptor ? UdpChannel.headerSize : 0;

            for (; ;)
            {
                var receiveResult = await _socket!.ReceiveFromAsync(
                    new ArraySegment<byte>(buffer, receiveOffset, buffer.Length - receiveOffset),
                    new IPEndPoint(IPAddress.Any, 0));

                try
                {
                    UdpChannel? channel;
                    lock (_lock)
                    {
                        if (_channels == null)
                            return;

                        if (!_channels.TryGetValue(receiveResult.RemoteEndPoint, out channel))
                        {
                            UdpChannel? newChannel = null;
                            try
                            {
                                newChannel = new UdpChannel(this, receiveResult.RemoteEndPoint);
                                newChannel.start();
                                _channels.Add(receiveResult.RemoteEndPoint, newChannel);

                                channel = newChannel;
                                newChannel = null;
                            }
                            finally
                            {
                                newChannel?.Dispose();
                            }
                        }
                    }

                    await channel.onReceiveDownstream(buffer, receiveOffset, receiveResult.ReceivedBytes);
                }
                catch (Exception ex)
                {
                    Console.WriteLine(ex.ToString());
                }
            }
        }

        internal async Task sendDownstream(byte[] buffer, int offset, int length, EndPoint remoteEndpoint)
        {
            await _socket!.SendToAsync(new ArraySegment<byte>(buffer, offset, length), remoteEndpoint);
        }

        public void removeChannel(EndPoint remoteEndpoint)
        {
            lock (_lock)
                _channels?.Remove(remoteEndpoint);
        }
    }
}
