using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class UdpChannel : IDisposable
    {
        public const int headerSize = 20;
        public const int footerSize = 32;

        UdpServer _server;
        Aes _cipher;
        HashAlgorithm _hasher;
        MessageTransform _downstreamTransform, _upstreamTransform;
        Socket? _socket;
        EndPoint _remoteEndPoint;
        EndPoint _upstreamEndpoint;
        object _lock = new object();
        TaskCompletionSource? _cancelExpiryTimer;

        public UdpChannel(UdpServer server, EndPoint remoteEndpoint)
        {
            _server = server;

            _hasher = SHA256.Create();
            {
                var hash = _hasher.ComputeHash(Encoding.UTF8.GetBytes(server.config.passphrase!));
                _cipher = Aes.Create();
                _cipher.KeySize = 256;
                _cipher.Key = hash;
                _cipher.IV = new byte[16];
                _cipher.Mode = CipherMode.ECB;
            }

            if (server.config.isEncryptor)
            {
                _upstreamTransform = new EncryptorCBC(_cipher);
                _downstreamTransform = new DecryptorCBC(_cipher);
            }
            else
            {
                _upstreamTransform = new DecryptorCBC(_cipher);
                _downstreamTransform = new EncryptorCBC(_cipher);
            }

            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _socket.Bind(new IPEndPoint(IPAddress.Any, 0));
            _remoteEndPoint = remoteEndpoint;
            _upstreamEndpoint = new IPEndPoint(IPAddress.Parse(server.config.remoteHost!), server.config.remotePort);
            _socket.Connect(_upstreamEndpoint);
        }

        public void Dispose()
        {
            _socket?.Dispose();
            _socket = null;

            _hasher.Dispose();
            _cipher.Dispose();

            _downstreamTransform.Dispose();
            _upstreamTransform.Dispose();
        }

        public void start()
        {
            Console.WriteLine($"Starting channel {_remoteEndPoint}.");

            _ = runDownstream();
            resetExpiryTimer();
        }

        private async Task runDownstream()
        {
            byte[] buffer = new byte[headerSize + _server.config.mtu + footerSize];
            int receiveOffset = _server.config.isEncryptor ? 0 : headerSize;
            int receiveEnd = buffer.Length - (_server.config.isEncryptor ? 0 : footerSize);

            try
            {
                for (; ; )
                {
                    var receiveResult = await _socket!.ReceiveFromAsync(
                        new ArraySegment<byte>(buffer, receiveOffset, receiveEnd - receiveOffset),
                        new IPEndPoint(IPAddress.Any, 0));
                    // if (receiveResult.RemoteEndPoint != _upstreamEndpoint)
                    //     continue;

                    resetExpiryTimer();

                    try
                    {
                        int start = receiveOffset;
                        int length = receiveResult.ReceivedBytes;

#if DEBUG
                        if (!_server.config.isEncryptor)
                        {
                            Console.WriteLine($"<< {length} bytes");
                            DebugUtil.dumpData(buffer, start, length);
                        }
#endif

                        if (!_downstreamTransform.transform(buffer, ref start, ref length))
                        {
#if DEBUG
                            Console.WriteLine("Ignored message with invalid digest");
#endif
                            continue;
                        }

#if DEBUG
                        if (_server.config.isEncryptor)
                        {
                            Console.WriteLine($">> {length} bytes");
                            DebugUtil.dumpData(buffer, start, length);
                        }
#endif

                        await _server.sendDownstream(buffer, start, length, _remoteEndPoint);
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine(ex.ToString());
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
            }
        }

        private void resetExpiryTimer()
        {
            TaskCompletionSource? originalExpiry;
            lock (_lock)
            {
                originalExpiry = _cancelExpiryTimer;
                _cancelExpiryTimer = new TaskCompletionSource();
            }

            originalExpiry?.SetResult();
            _ = monitorExpiry(_cancelExpiryTimer.Task);
        }

        private async Task monitorExpiry(Task cancel)
        {
            var delayTask = Task.Delay(_server.config.channelExpiryTimeout);
            if (await Task.WhenAny(delayTask, cancel) == delayTask)
            {
                _server.removeChannel(_remoteEndPoint);

                lock (_lock)
                {
                    // Just mark as expired, dispose outside lock
                }
                
                Dispose();
                Console.WriteLine($"Channel {_remoteEndPoint} expired.");
            }
        }

        public async Task onReceiveDownstream(byte[] buffer, int start, int length)
        {
#if DEBUG
            if (_server.config.isEncryptor)
            {
                Console.WriteLine($"<< {length} bytes");
                DebugUtil.dumpData(buffer, start, length);
            }
#endif

            resetExpiryTimer();
            if (!_upstreamTransform.transform(buffer, ref start, ref length))
            {
#if DEBUG
                Console.WriteLine("Ignored mesasge with invalid digest");
#endif
                return;
            }

#if DEBUG
            if (!_server.config.isEncryptor)
            {
                Console.WriteLine($"<< {length} bytes");
                DebugUtil.dumpData(buffer, start, length);
            }
#endif

            await _socket!.SendToAsync(new ArraySegment<byte>(buffer, start, length), _upstreamEndpoint);
        }
    }
}
