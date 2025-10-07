using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class UdpServer : IDisposable
    {
        Config _config;
        object _lock = new object();
        bool _disposed = false;
        Socket? _socket = null;
        Dictionary<EndPoint, UdpChannel>? _channels = new Dictionary<EndPoint, UdpChannel>();

        public Config config => _config;

        public UdpServer(Config config)
        {
            _config = config;
        }

        public void Dispose()
        {
            Socket? socket;
            Dictionary<EndPoint, UdpChannel>? originalChannels;
            lock (_lock)
            {
                socket = _socket;
                _socket = null;
                _disposed = true;
                originalChannels = _channels;
                _channels = null;
            }

            socket?.Dispose();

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

            for (; ; )
            {
                try
                {
                    using (var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp))
                    {
                        socket.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
                        _socket = socket;

                        for (; ; )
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
                }
                catch (Exception ex)
                {
                    Console.WriteLine(ex.ToString());
                }
                finally
                {
                    _socket = null;
                }

                lock (_lock)
                    if (_disposed)
                        break;

                await Task.Delay(5000);
            }
        }

        internal async Task sendDownstream(byte[] buffer, int offset, int length, EndPoint remoteEndpoint)
        {
            var socket = _socket;
            if (socket != null)
                await socket.SendToAsync(new ArraySegment<byte>(buffer, offset, length), remoteEndpoint);
        }

        public void removeChannel(EndPoint remoteEndpoint)
        {
            lock (_lock)
                _channels?.Remove(remoteEndpoint);
        }
    }
}
